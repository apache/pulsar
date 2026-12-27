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
package org.apache.pulsar.broker.service.persistent;

import static org.apache.bookkeeper.mledger.ManagedCursor.CURSOR_INTERNAL_PROPERTY_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorContainerImpl;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionFencedException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.transaction.buffer.impl.InMemTransactionBufferProvider;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleState;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class PersistentSubscriptionTest {

    private PulsarTestContext pulsarTestContext;
    private ManagedLedger ledgerMock;
    private ManagedCursorImpl cursorMock;
    private PersistentTopic topic;
    private PersistentSubscription persistentSubscription;
    private Consumer consumerMock;
    private ManagedLedgerConfig managedLedgerConfigMock;

    final String successTopicName = "persistent://prop/ns-abc/successTopic";
    final String subName = "subscriptionName";

    final TxnID txnID1 = new TxnID(1, 1);
    final TxnID txnID2 = new TxnID(1, 2);

    @BeforeMethod
    public void setup() throws Exception {
        pulsarTestContext = PulsarTestContext.builderForNonStartableContext()
                .spyByDefault()
                .configCustomizer(config -> {
                    config.setTransactionCoordinatorEnabled(true);
                    config.setTransactionPendingAckStoreProviderClassName(
                            CustomTransactionPendingAckStoreProvider.class.getName());
                    config.setTransactionBufferProviderClassName(InMemTransactionBufferProvider.class.getName());
                })
                .useTestPulsarResources()
                .build();

        NamespaceResources namespaceResources = pulsarTestContext.getPulsarResources().getNamespaceResources();
        doReturn(Optional.of(new Policies())).when(namespaceResources)
                .getPoliciesIfCached(any());

        ledgerMock = mock(ManagedLedgerImpl.class);
        cursorMock = mock(ManagedCursorImpl.class);
        managedLedgerConfigMock = mock(ManagedLedgerConfig.class);
        doReturn(new ManagedCursorContainerImpl()).when(ledgerMock).getCursors();
        doReturn("mockCursor").when(cursorMock).getName();
        doReturn(PositionFactory.create(1, 50)).when(cursorMock).getMarkDeletedPosition();
        doReturn(ledgerMock).when(cursorMock).getManagedLedger();
        doReturn(managedLedgerConfigMock).when(ledgerMock).getConfig();
        doReturn(false).when(managedLedgerConfigMock).isAutoSkipNonRecoverableData();

        topic = new PersistentTopic(successTopicName, ledgerMock, pulsarTestContext.getBrokerService());

        consumerMock = mock(Consumer.class);

        persistentSubscription = new PersistentSubscription(topic, subName, cursorMock, false);
    }

    @AfterMethod(alwaysRun = true)
    public void teardown() throws Exception {
        if (pulsarTestContext != null) {
            pulsarTestContext.close();
            pulsarTestContext = null;
        }
    }

    @Test
    public void testTopicCloseCanBeRetriedAfterDispatcherCloseFailsImmediately() {
        RuntimeException failure = new RuntimeException("dispatcher close failed");
        Dispatcher testDispatcher = mock(Dispatcher.class);
        doReturn(CompletableFuture.failedFuture(failure), CompletableFuture.completedFuture(null))
                .when(testDispatcher).close(anyBoolean(), any());

        assertTopicCloseFailsAndCanBeRetried(testDispatcher, failure);
    }

    @Test
    public void testTopicCloseCanBeRetriedAfterDispatcherCloseThrows() {
        RuntimeException failure = new RuntimeException("dispatcher close failed");
        Dispatcher testDispatcher = mock(Dispatcher.class);
        doThrow(failure).doReturn(CompletableFuture.completedFuture(null))
                .when(testDispatcher).close(anyBoolean(), any());

        assertTopicCloseFailsAndCanBeRetried(testDispatcher, failure);
    }

    private void assertTopicCloseFailsAndCanBeRetried(Dispatcher testDispatcher, Throwable failure) {
        persistentSubscription.dispatcher = testDispatcher;
        topic.getSubscriptions().put(subName, persistentSubscription);
        doAnswer(invocation -> {
            invocation.<AsyncCallbacks.CloseCallback>getArgument(0).closeComplete(null);
            return null;
        }).when(ledgerMock).asyncClose(any(AsyncCallbacks.CloseCallback.class), any());
        NamespaceService namespaceService = pulsarTestContext.getPulsarService().getNamespaceService();
        doReturn(CompletableFuture.completedFuture(mock(NamespaceBundle.class)))
                .when(namespaceService).getBundleAsync(any());

        assertThat(topic.close()).as("close while the dispatcher fails to close")
                .failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().havingRootCause().isSameAs(failure);
        assertThat(topic.isClosingOrDeleting()).as("topic is closing after the failed close").isFalse();

        assertThat(topic.close()).as("close after the dispatcher has recovered").succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testNonDurableSubscriptionResetFencesQueuedAndNewConsumers() throws Exception {
        Dispatcher testDispatcher = mock(Dispatcher.class);
        List<Consumer> consumers = new ArrayList<>();
        doReturn(consumers).when(testDispatcher).getConsumers();
        doAnswer(invocation -> !consumers.isEmpty()).when(testDispatcher).isConsumerConnected();
        doReturn(CompletableFuture.completedFuture(null)).when(testDispatcher).close();
        doAnswer(invocation -> {
            consumers.add(invocation.getArgument(0));
            return CompletableFuture.completedFuture(null);
        }).when(testDispatcher).addConsumer(any());
        doAnswer(invocation -> {
            consumers.remove(invocation.getArgument(0));
            return null;
        }).when(testDispatcher).removeConsumer(any());

        boolean transactionCoordinatorEnabled = pulsarTestContext.getConfig().isTransactionCoordinatorEnabled();
        try {
            pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(false);
            persistentSubscription = new PersistentSubscription(topic, subName, cursorMock, false) {
                @Override
                protected Dispatcher reuseOrCreateDispatcher(Dispatcher currentDispatcher, Consumer consumer) {
                    return testDispatcher;
                }
            };
        } finally {
            pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(transactionCoordinatorEnabled);
        }

        Consumer firstConsumer = mock(Consumer.class);
        doReturn(CommandSubscribe.SubType.Exclusive).when(firstConsumer).subType();
        doReturn(new ConsumerStatsImpl()).when(firstConsumer).getStats();
        persistentSubscription.addConsumer(firstConsumer).get(5, TimeUnit.SECONDS);
        doAnswer(invocation -> {
            persistentSubscription.removeConsumer(firstConsumer, true);
            return CompletableFuture.completedFuture(null);
        }).when(testDispatcher).disconnectActiveConsumers(true);

        List<AsyncCallbacks.ResetCursorCallback> resetCallbacks = new ArrayList<>();
        doAnswer(invocation -> {
            resetCallbacks.add(invocation.getArgument(2));
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        CompletableFuture<Void> resetFuture = persistentSubscription.resetCursor(PositionFactory.create(1, 20));
        assertThat(resetFuture.isDone()).isFalse();
        assertThat(resetCallbacks).hasSize(1);

        Consumer waitingConsumer = mock(Consumer.class);
        doReturn(CommandSubscribe.SubType.Exclusive).when(waitingConsumer).subType();
        CompletableFuture<Void> waitingConsumerFuture = persistentSubscription.addConsumer(waitingConsumer);
        assertThat(waitingConsumerFuture.isDone()).isFalse();
        verify(ledgerMock, never()).asyncDeleteCursor(any(), any(), any());

        resetCallbacks.get(0).resetComplete(null);

        assertThat(resetFuture.isDone()).isTrue();
        resetFuture.get(5, TimeUnit.SECONDS);
        assertThat(waitingConsumerFuture.isDone()).isTrue();
        Throwable waitingConsumerError = waitingConsumerFuture.handle((ignored, error) -> error)
                .get(5, TimeUnit.SECONDS);
        assertThat(waitingConsumerError).hasRootCauseInstanceOf(SubscriptionFencedException.class);

        Consumer newConsumer = mock(Consumer.class);
        doReturn(CommandSubscribe.SubType.Exclusive).when(newConsumer).subType();
        CompletableFuture<Void> newConsumerFuture = persistentSubscription.addConsumer(newConsumer);
        assertThat(newConsumerFuture.isDone()).isTrue();
        Throwable newConsumerError = newConsumerFuture.handle((ignored, error) -> error)
                .get(5, TimeUnit.SECONDS);
        assertThat(newConsumerError).hasRootCauseInstanceOf(SubscriptionFencedException.class);
        verify(testDispatcher).addConsumer(firstConsumer);
    }

    @Test
    public void testNonDurableSubscriptionRemainsReservedUntilCursorDeletionCompletes() throws Exception {
        Dispatcher testDispatcher = mock(Dispatcher.class);
        List<Consumer> consumers = new ArrayList<>();
        doReturn(consumers).when(testDispatcher).getConsumers();
        doAnswer(invocation -> !consumers.isEmpty()).when(testDispatcher).isConsumerConnected();
        doReturn(CompletableFuture.completedFuture(null)).when(testDispatcher).close();
        doAnswer(invocation -> {
            consumers.add(invocation.getArgument(0));
            return CompletableFuture.completedFuture(null);
        }).when(testDispatcher).addConsumer(any());
        doAnswer(invocation -> {
            consumers.remove(invocation.getArgument(0));
            return null;
        }).when(testDispatcher).removeConsumer(any());

        CompletableFuture<Void> statsRequested = new CompletableFuture<>();
        boolean transactionCoordinatorEnabled = pulsarTestContext.getConfig().isTransactionCoordinatorEnabled();
        try {
            pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(false);
            persistentSubscription = new PersistentSubscription(topic, subName, cursorMock, false) {
                @Override
                protected Dispatcher reuseOrCreateDispatcher(Dispatcher currentDispatcher, Consumer consumer) {
                    return testDispatcher;
                }

                @Override
                public CompletableFuture<SubscriptionStatsImpl> getStatsAsync(GetStatsOptions getStatsOptions) {
                    statsRequested.complete(null);
                    return CompletableFuture.completedFuture(new SubscriptionStatsImpl());
                }
            };
        } finally {
            pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(transactionCoordinatorEnabled);
        }
        topic.getSubscriptions().put(subName, persistentSubscription);

        Consumer firstConsumer = mock(Consumer.class);
        doReturn(CommandSubscribe.SubType.Exclusive).when(firstConsumer).subType();
        doReturn(new ConsumerStatsImpl()).when(firstConsumer).getStats();
        persistentSubscription.addConsumer(firstConsumer).get(5, TimeUnit.SECONDS);

        CompletableFuture<AsyncCallbacks.DeleteCursorCallback> deleteCallback = new CompletableFuture<>();
        doAnswer(invocation -> {
            deleteCallback.complete(invocation.getArgument(1));
            return null;
        }).when(ledgerMock).asyncDeleteCursor(any(), any(), any());
        doCallRealMethod().when(ledgerMock).deleteCursor(any());

        persistentSubscription.removeConsumer(firstConsumer, false);
        AsyncCallbacks.DeleteCursorCallback callback = deleteCallback.get(5, TimeUnit.SECONDS);
        try {
            assertThat(topic.getSubscription(subName)).isSameAs(persistentSubscription);
        } finally {
            callback.deleteCursorComplete(null);
        }

        statsRequested.get(5, TimeUnit.SECONDS);
        assertThat(topic.getSubscription(subName)).isNull();
    }

    @Test
    public void testCanAcknowledgeAndAbortForTransaction() throws Exception {
        List<MutablePair<Position, Integer>> positionsPair = new ArrayList<>();
        positionsPair.add(new MutablePair<>(PositionFactory.create(2, 1), 0));
        positionsPair.add(new MutablePair<>(PositionFactory.create(2, 3), 0));
        positionsPair.add(new MutablePair<>(PositionFactory.create(2, 5), 0));

        doAnswer((invocationOnMock) -> {
            ((AsyncCallbacks.DeleteCallback) invocationOnMock.getArguments()[1])
                    .deleteComplete(invocationOnMock.getArguments()[2]);
            return null;
        }).when(cursorMock).asyncDelete(any(List.class), any(AsyncCallbacks.DeleteCallback.class), any());

        doReturn(CommandSubscribe.SubType.Exclusive).when(consumerMock).subType();
        Awaitility.await().until(() -> {
            try {
                persistentSubscription.addConsumer(consumerMock);
                return true;
            } catch (Exception e) {
                return false;
            }
        });

        // Single ack for txn1
        persistentSubscription.transactionIndividualAcknowledge(txnID1, positionsPair);

        List<Position> positions = new ArrayList<>();
        positions.add(PositionFactory.create(1, 100));

        // Cumulative ack for txn1
        persistentSubscription.transactionCumulativeAcknowledge(txnID1, positions).get();

        positions.clear();
        positions.add(PositionFactory.create(2, 1));

        // Can not single ack message already acked.
        try {
            persistentSubscription.transactionIndividualAcknowledge(txnID2, positionsPair).get();
            fail("Single acknowledge for transaction2 should fail. ");
        } catch (ExecutionException e) {
            assertEquals(e.getCause().getMessage(), "[persistent://prop/ns-abc/successTopic][subscriptionName] "
                    + "Transaction:(1,2) try to ack message:2:1 in pending ack status.");
        }

        positions.clear();
        positions.add(PositionFactory.create(2, 50));

        // Can not cumulative ack message for another txn.
        try {
            persistentSubscription.transactionCumulativeAcknowledge(txnID2, positions).get();
            fail("Cumulative acknowledge for transaction2 should fail. ");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof TransactionConflictException);
            assertEquals(e.getCause().getMessage(), "[persistent://prop/ns-abc/successTopic]"
                    + "[subscriptionName] Transaction:(1,2) try to cumulative batch ack position: "
                    + "2:50 within range of current currentPosition: 1:100");
        }

        List<Position> positionList = new ArrayList<>();
        positionList.add(PositionFactory.create(1, 1));
        positionList.add(PositionFactory.create(1, 3));
        positionList.add(PositionFactory.create(1, 5));
        positionList.add(PositionFactory.create(3, 1));
        positionList.add(PositionFactory.create(3, 3));
        positionList.add(PositionFactory.create(3, 5));

        // Acknowledge from normal consumer will succeed ignoring message acked by ongoing transaction.
        persistentSubscription.acknowledgeMessage(positionList, AckType.Individual, Collections.emptyMap());

        //Abort txn.
        persistentSubscription.endTxn(txnID1.getMostSigBits(), txnID2.getLeastSigBits(), TxnAction.ABORT_VALUE, -1);

        positions.clear();
        positions.add(PositionFactory.create(2, 50));

        // Retry above ack, will succeed. As abort has clear pending_ack for those messages.
        persistentSubscription.transactionCumulativeAcknowledge(txnID2, positions);

        positionsPair.clear();
        positionsPair.add(new MutablePair(PositionFactory.create(2, 1), 0));

        persistentSubscription.transactionIndividualAcknowledge(txnID2, positionsPair);
    }

    @Test
    public void testAcknowledgeUpdateCursorLastActive() throws Exception {
        doAnswer((invocationOnMock) -> {
            ((AsyncCallbacks.DeleteCallback) invocationOnMock.getArguments()[1])
                    .deleteComplete(invocationOnMock.getArguments()[2]);
            return null;
        }).when(cursorMock).asyncDelete(any(List.class), any(AsyncCallbacks.DeleteCallback.class), any());

        doCallRealMethod().when(cursorMock).updateLastActive();
        doCallRealMethod().when(cursorMock).getLastActive();

        List<Position> positionList = new ArrayList<>();
        positionList.add(PositionFactory.create(1, 1));
        long beforeAcknowledgeTimestamp = System.currentTimeMillis();
        Thread.sleep(1);
        persistentSubscription.acknowledgeMessage(positionList, AckType.Individual, Collections.emptyMap());

        // `acknowledgeMessage` should update cursor last active
        assertTrue(persistentSubscription.cursor.getLastActive() > beforeAcknowledgeTimestamp);
    }

    @Test
    public void testGetReplicatedSubscriptionConfiguration() {
        Map<String, Long> properties = PersistentSubscription.getBaseCursorProperties(true);
        assertThat(properties).containsEntry(PersistentSubscription.REPLICATED_SUBSCRIPTION_PROPERTY, 1L);
        ManagedCursor cursor = mock(ManagedCursor.class);
        doReturn(properties).when(cursor).getProperties();
        Optional<Boolean> replicatedSubscriptionConfiguration =
                PersistentSubscription.getReplicatedSubscriptionConfiguration(cursor);
        assertThat(replicatedSubscriptionConfiguration).isNotEmpty().get().isEqualTo(Boolean.TRUE);

        properties = Map.of(PersistentSubscription.REPLICATED_SUBSCRIPTION_PROPERTY, 10L);
        doReturn(properties).when(cursor).getProperties();
        replicatedSubscriptionConfiguration =
                PersistentSubscription.getReplicatedSubscriptionConfiguration(cursor);
        assertThat(replicatedSubscriptionConfiguration).isEmpty();
        properties = Map.of(PersistentSubscription.REPLICATED_SUBSCRIPTION_PROPERTY, -1L);
        doReturn(properties).when(cursor).getProperties();
        replicatedSubscriptionConfiguration =
                PersistentSubscription.getReplicatedSubscriptionConfiguration(cursor);
        assertThat(replicatedSubscriptionConfiguration).isEmpty();

        properties = PersistentSubscription.getBaseCursorProperties(false);
        doReturn(properties).when(cursor).getProperties();
        replicatedSubscriptionConfiguration =
                PersistentSubscription.getReplicatedSubscriptionConfiguration(cursor);
        assertThat(replicatedSubscriptionConfiguration).isEmpty();

        properties = PersistentSubscription.getBaseCursorProperties(null);
        doReturn(properties).when(cursor).getProperties();
        replicatedSubscriptionConfiguration =
                PersistentSubscription.getReplicatedSubscriptionConfiguration(cursor);
        assertThat(replicatedSubscriptionConfiguration).isEmpty();
    }

    @Test
    public void testGetSubscriptionPropertiesReflectsLiveCursorUpdates() throws Exception {
        Map<String, String> backing = new ConcurrentHashMap<>();
        doReturn(backing).when(cursorMock).getCursorProperties();
        doAnswer(inv -> {
            backing.put(inv.getArgument(0), inv.getArgument(1));
            return CompletableFuture.completedFuture(null);
        }).when(cursorMock).putCursorProperty(any(), any());
        doReturn(false).when(cursorMock).isDurable();

        assertThat(persistentSubscription.getSubscriptionProperties()).isEmpty();

        String bucketKey = CURSOR_INTERNAL_PROPERTY_PREFIX + "delayed.bucket_100_100";
        persistentSubscription.getCursor().putCursorProperty(bucketKey, "42").get();

        Map<String, String> live = persistentSubscription.getSubscriptionProperties();
        assertThat(live).containsEntry(bucketKey, "42");

        SubscriptionStatsImpl stats = persistentSubscription
                .getStatsAsync(new GetStatsOptions(false, false, false, false, false)).get();
        assertThat(stats.subscriptionProperties)
                .isSameAs(live)
                .containsEntry(bucketKey, "42");
    }

    @Test
    public void testGetStatsAsyncSkipsKeySharedHashRangesWhenConsumerDetailsSkipped() throws Exception {
        var dispatcher = mock(PersistentStickyKeyDispatcherMultipleConsumers.class);
        persistentSubscription.dispatcher = dispatcher;
        doReturn(SubType.Key_Shared).when(dispatcher).getType();
        doReturn(new CopyOnWriteArrayList<>(List.of(consumerMock))).when(dispatcher).getConsumers();
        doReturn(KeySharedMode.AUTO_SPLIT).when(dispatcher).getKeySharedMode();
        doReturn(true).when(dispatcher).isAllowOutOfOrderDelivery();
        doReturn(new ConsumerStatsImpl()).when(consumerMock).getStatsWithoutDrainingHashes();
        doReturn(new ConsumerStatsImpl()).when(consumerMock).getStats();
        doReturn(Map.of(consumerMock, List.of(Range.of(0, 10)))).when(dispatcher).getConsumerKeyHashRanges();

        var options = GetStatsOptions.builder().skipKeySharedConsumerDetails(true).build();
        var summary = persistentSubscription.getStatsAsync(options).get(5, TimeUnit.SECONDS);
        verify(dispatcher, never()).getConsumerKeyHashRanges();
        assertThat(summary.consumers).hasSize(1);
        assertThat(summary.consumers.get(0).keyHashRangeArrays).isNull();

        var details = persistentSubscription.getStatsAsync(GetStatsOptions.builder().build())
                .get(5, TimeUnit.SECONDS);
        verify(dispatcher).getConsumerKeyHashRanges();
        assertThat(details.consumers).hasSize(1);
        assertThat(details.consumers.get(0).keyHashRangeArrays).hasSize(1);
        assertThat(details.consumers.get(0).keyHashRangeArrays.get(0)).containsExactly(0, 10);
    }

    @Test
    public void testReplicatedAckReleasesPendingAcksOutsideSubscriptionMonitor() throws Exception {
        Dispatcher testDispatcher = mock(Dispatcher.class);
        persistentSubscription.dispatcher = testDispatcher;
        // the cursor can complete the mark-delete synchronously, for example when it's rate limited
        doAnswer(invocation -> {
            invocation.<AsyncCallbacks.MarkDeleteCallback>getArgument(2).markDeleteComplete(invocation.getArgument(3));
            return null;
        }).when(cursorMock).asyncMarkDelete(any(), any(), any(), any());
        AtomicBoolean heldSubscriptionMonitor = new AtomicBoolean();
        doAnswer(invocation -> {
            heldSubscriptionMonitor.set(Thread.holdsLock(persistentSubscription));
            return null;
        }).when(testDispatcher).markDeletePositionMoveForward();

        persistentSubscription.acknowledgeReplicatedSubscriptionMessage(PositionFactory.create(1, 60),
                cursorMock.getMarkDeletedPosition(), null, false).get(5, TimeUnit.SECONDS);

        verify(testDispatcher).markDeletePositionMoveForward();
        assertThat(heldSubscriptionMonitor).isFalse();
    }

    @Test
    public void testFailedReplicatedAckReleasesPendingAcksWhenMarkDeleteMoved() {
        Dispatcher testDispatcher = mock(Dispatcher.class);
        persistentSubscription.dispatcher = testDispatcher;
        Position markDeleteBeforeAck = cursorMock.getMarkDeletedPosition();
        ManagedLedgerException failure = new ManagedLedgerException("mark-delete failed");
        doAnswer(invocation -> {
            // the cursor moves the in-memory mark-delete position before the persistence fails, and the receiver
            // doesn't retry an update that the position already covers
            doReturn(invocation.getArgument(0)).when(cursorMock).getMarkDeletedPosition();
            invocation.<AsyncCallbacks.MarkDeleteCallback>getArgument(2)
                    .markDeleteFailed(failure, invocation.getArgument(3));
            return null;
        }).when(cursorMock).asyncMarkDelete(any(), any(), any(), any());

        assertThat(persistentSubscription.acknowledgeReplicatedSubscriptionMessage(PositionFactory.create(1, 60),
                markDeleteBeforeAck, null, false))
                .failsWithin(5, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCause(failure);

        verify(testDispatcher).markDeletePositionMoveForward();
    }

    @Test
    public void testFailedReplicatedAckKeepsPendingAcksWhenMarkDeleteDidNotMove() {
        Dispatcher testDispatcher = mock(Dispatcher.class);
        persistentSubscription.dispatcher = testDispatcher;
        ManagedLedgerException failure = new ManagedLedgerException("mark-delete failed");
        doAnswer(invocation -> {
            invocation.<AsyncCallbacks.MarkDeleteCallback>getArgument(2)
                    .markDeleteFailed(failure, invocation.getArgument(3));
            return null;
        }).when(cursorMock).asyncMarkDelete(any(), any(), any(), any());

        assertThat(persistentSubscription.acknowledgeReplicatedSubscriptionMessage(PositionFactory.create(1, 60),
                cursorMock.getMarkDeletedPosition(), null, false))
                .failsWithin(5, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCause(failure);

        // the receiver retries the update, so the cleanup runs when that retry moves the position
        verify(testDispatcher, never()).markDeletePositionMoveForward();
    }

    @Test
    public void testRejectedReplicatedAckDoesNotReleasePendingAcks() throws Exception {
        Dispatcher testDispatcher = mock(Dispatcher.class);
        persistentSubscription.dispatcher = testDispatcher;

        persistentSubscription.acknowledgeReplicatedSubscriptionMessage(PositionFactory.create(1, 60),
                cursorMock.getMarkDeletedPosition(), null, true).get(5, TimeUnit.SECONDS);

        verify(cursorMock, never()).asyncMarkDelete(any(), any(), any(), any());
        verify(testDispatcher, never()).markDeletePositionMoveForward();
    }

    @Test
    public void testResetCursorWhenPendingAckRebuildFails() {
        CompletableFuture<Void> persisted = new CompletableFuture<>();
        doAnswer(invocation -> {
            AsyncCallbacks.ResetCursorCallback callback = invocation.getArgument(2);
            persisted.thenRun(() -> callback.resetComplete(null));
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        try (var handles = mockConstruction(PendingAckHandleImpl.class)) {
            var subscription = new PersistentSubscription(topic, subName, cursorMock, false);
            var failure = new IllegalStateException("Failed to rebuild pending acks");
            doThrow(failure).doNothing().when(handles.constructed().get(0)).rebuildIndividualAckPositionsAfterReset();

            Position target = PositionFactory.create(1, 20);
            CompletableFuture<Void> reset = subscription.resetCursor(target);
            assertThat(reset).isNotDone();
            persisted.complete(null);

            assertThatThrownBy(() -> reset.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            assertThat(subscription.resetCursor(target)).succeedsWithin(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testFailedDeleteDuringResetKeepsSubscriptionFenced() {
        Dispatcher testDispatcher = mock(Dispatcher.class);
        doReturn(true).when(testDispatcher).isConsumerConnected();
        doReturn(CompletableFuture.completedFuture(null)).when(testDispatcher).disconnectActiveConsumers(true);
        persistentSubscription.dispatcher = testDispatcher;
        doReturn(Collections.emptyNavigableMap()).when(ledgerMock).getLedgersInfo();
        CompletableFuture<Void> lookup = new CompletableFuture<>();
        doAnswer(invocation -> {
            AsyncCallbacks.FindEntryCallback callback = invocation.getArgument(4);
            Object context = invocation.getArgument(5);
            lookup.thenRun(() -> callback.findEntryComplete(PositionFactory.create(1, 20), context));
            return null;
        }).when(cursorMock).asyncFindNewestMatching(any(), any(), any(), any(), any(), any(), anyBoolean());
        completeCursorResets();

        CompletableFuture<Void> reset = persistentSubscription.resetCursor(100L);
        assertThat(reset).isNotDone();
        // The consumers stay connected until the reset has found the position.
        assertThat(persistentSubscription.delete()).failsWithin(5, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(BrokerServiceException.SubscriptionBusyException.class);

        assertThat(persistentSubscription.resetCursor(PositionFactory.create(1, 30)))
                .as("second reset while the first one is in progress")
                .failsWithin(5, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(BrokerServiceException.SubscriptionBusyException.class);

        lookup.complete(null);
        assertThat(reset).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(persistentSubscription.resetCursor(PositionFactory.create(1, 30)))
                .as("reset after the first one has ended").succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test(dataProvider = "dispatcherCloseFails")
    public void testFailedDeleteAfterCloseKeepsSubscriptionFenced(boolean dispatcherCloseFails) {
        RuntimeException failure = new RuntimeException("delete failed");
        PersistentSubscription subscription = newSubscriptionWithFailingDelete(dispatcherCloseFails, failure);
        assertThat(subscription.close(true, Optional.empty())).succeedsWithin(5, TimeUnit.SECONDS);

        assertThat(subscription.delete()).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().havingRootCause().isSameAs(failure);

        assertThat(subscription.resetCursor(PositionFactory.create(1, 30))).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().withCauseInstanceOf(BrokerServiceException.SubscriptionBusyException.class);
    }

    @DataProvider
    public Object[][] dispatcherCloseFails() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "dispatcherCloseFails")
    public void testFailedDeleteOpensItsOwnFence(boolean dispatcherCloseFails) {
        RuntimeException failure = new RuntimeException("delete failed");
        PersistentSubscription subscription = newSubscriptionWithFailingDelete(dispatcherCloseFails, failure);

        assertThat(subscription.delete()).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().havingRootCause().isSameAs(failure);

        assertThat(subscription.resetCursor(PositionFactory.create(1, 30))).succeedsWithin(5, TimeUnit.SECONDS);
    }

    /** The delete fails either when the topic deletes the cursor, or afterwards when the dispatcher is closed. */
    private PersistentSubscription newSubscriptionWithFailingDelete(boolean dispatcherCloseFails, Throwable failure) {
        CompletableFuture<Void> failed = CompletableFuture.failedFuture(failure);
        CompletableFuture<Void> succeeded = CompletableFuture.completedFuture(null);
        PersistentTopic spiedTopic = spy(topic);
        doReturn(dispatcherCloseFails ? succeeded : failed).when(spiedTopic).unsubscribe(eq(subName), any());
        Dispatcher testDispatcher = mock(Dispatcher.class);
        doReturn(dispatcherCloseFails ? failed : succeeded).when(testDispatcher).close();
        doReturn(succeeded).when(testDispatcher).close(anyBoolean(), any());
        completeCursorResets();
        PersistentSubscription subscription = new PersistentSubscription(spiedTopic, subName, cursorMock, false);
        // A reset waits for the recovery of the pending acks, which fails if the delete closes them before it is done
        assertThat(subscription.getPendingAckHandle().pendingAckHandleFuture()).succeedsWithin(5, TimeUnit.SECONDS);
        subscription.dispatcher = testDispatcher;
        return subscription;
    }

    private void completeCursorResets() {
        doAnswer(invocation -> {
            invocation.<AsyncCallbacks.ResetCursorCallback>getArgument(2).resetComplete(null);
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());
    }

    public static class CustomTransactionPendingAckStoreProvider implements TransactionPendingAckStoreProvider {
        @Override
        public CompletableFuture<PendingAckStore> newPendingAckStore(PersistentSubscription subscription) {
            return CompletableFuture.completedFuture(new PendingAckStore() {
                @Override
                public void replayAsync(PendingAckHandleImpl pendingAckHandle, ExecutorService executorService) {
                    try {
                        Field field = PendingAckHandleState.class.getDeclaredField("state");
                        field.setAccessible(true);
                        field.set(pendingAckHandle, PendingAckHandleState.State.Ready);
                        pendingAckHandle.completeHandleFuture();
                    } catch (NoSuchFieldException | IllegalAccessException e) {
                        fail();
                    }
                }

                @Override
                public CompletableFuture<Void> closeAsync() {
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletableFuture<Void> appendIndividualAck(TxnID txnID,
                                                                   List<MutablePair<Position, Integer>> positions) {
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletableFuture<Void> appendCumulativeAck(TxnID txnID, Position position) {
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletableFuture<Void> appendCommitMark(TxnID txnID, AckType ackType) {
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletableFuture<Void> appendAbortMark(TxnID txnID, AckType ackType) {
                    return CompletableFuture.completedFuture(null);
                }
            });
        }

        @Override
        public CompletableFuture<Boolean> checkInitializedBefore(PersistentSubscription subscription) {
            return CompletableFuture.completedFuture(true);
        }
    }
}
