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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.channel.DefaultEventLoop;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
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
import org.apache.bookkeeper.mledger.impl.NonDurableCursorImpl;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionFencedException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.PendingAcksMap;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.transaction.buffer.impl.InMemTransactionBufferProvider;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandle;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.broker.transaction.pendingack.impl.InMemoryPendingAckStoreProvider;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.policies.data.HierarchyTopicPolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PolicyHierarchyValue;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;
import org.apache.pulsar.utils.TestLogAppender;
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

    @SuppressWarnings("deprecation")
    @BeforeMethod
    public void setup() throws Exception {
        pulsarTestContext = PulsarTestContext.builderForNonStartableContext()
                .spyByDefault()
                .configCustomizer(config -> {
                    config.setTransactionCoordinatorEnabled(true);
                    config.setTransactionPendingAckStoreProviderClassName(
                            InMemoryPendingAckStoreProvider.class.getName());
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
    public void testTerminationWaitsForUnreadCompactedBacklog() {
        var compactedCursor = mock(NonDurableCursorImpl.class);
        doReturn(subName).when(compactedCursor).getName();
        doReturn(ledgerMock).when(compactedCursor).getManagedLedger();
        doReturn(PositionFactory.create(1, 50)).when(compactedCursor).getMarkDeletedPosition();
        doReturn(true).when(compactedCursor).isReadCompacted();
        // The precise count sees only retained ledgers. The snapshot still has unread entries.
        doReturn(true, false).when(compactedCursor).hasBacklog(false);
        var subscription = new PersistentSubscription(topic, subName, compactedCursor, false);
        subscription.dispatcher = mock(Dispatcher.class);
        doReturn(List.of(consumerMock)).when(subscription.dispatcher).getConsumers();

        subscription.topicTerminated();
        verify(consumerMock, never()).reachedEndOfTopic();

        doReturn(true).when(ledgerMock).isTerminationComplete();
        subscription.checkEndOfTopic();
        verify(consumerMock).reachedEndOfTopic();
    }

    @Test
    public void testSkipNotifiesMigrationOnlyAfterSuccess() throws Exception {
        PersistentTopic migratedTopic = spy(topic);
        doReturn(true).when(ledgerMock).isTerminationComplete();
        doReturn(true).when(ledgerMock).isMigrated();
        doReturn(CompletableFuture.completedFuture(Optional.empty())).when(migratedTopic).getMigratedClusterUrlAsync();
        var subscription = new PersistentSubscription(migratedTopic, subName, cursorMock, false);
        subscription.dispatcher = mock(Dispatcher.class);
        doReturn(List.of(consumerMock)).when(subscription.dispatcher).getConsumers();
        List<AsyncCallbacks.SkipEntriesCallback> callbacks = new ArrayList<>();
        doAnswer(invocation -> {
            callbacks.add(invocation.getArgument(2));
            return null;
        }).when(cursorMock).asyncSkipEntries(anyInt(), any(), any(), any());

        var failed = subscription.skipMessages(1);
        callbacks.get(0).skipEntriesFailed(new ManagedLedgerException("skip failed"), null);
        assertThat(failed.isCompletedExceptionally()).isTrue();
        verify(consumerMock, never()).topicMigrated(any());
        verify(consumerMock, never()).reachedEndOfTopic();

        var retry = subscription.skipMessages(1);
        callbacks.get(1).skipEntriesComplete(null);
        retry.get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> verify(consumerMock).topicMigrated(any()));
        verify(consumerMock, never()).reachedEndOfTopic();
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

        assertThat(topic.close()).as("close while the dispatcher fails to close")
                .failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().havingRootCause().isSameAs(failure);
        assertThat(topic.isClosingOrDeleting()).as("topic is closing after the failed close").isFalse();

        assertThat(topic.close()).as("close after the dispatcher has recovered").succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testRepeatedClearBacklogQueuesFreshClearBehindInFlightOne() throws Exception {
        List<AsyncCallbacks.ClearBacklogCallback> callbacks = new ArrayList<>();
        doAnswer(invocation -> {
            callbacks.add(invocation.getArgument(0));
            return null;
        }).when(cursorMock).asyncClearBacklog(any(AsyncCallbacks.ClearBacklogCallback.class), any());

        CompletableFuture<Void> firstClear = persistentSubscription.clearBacklog();
        Awaitility.await().untilAsserted(() -> assertThat(callbacks).hasSize(1));

        // While the first clear is in progress, a repeated clear queues a fresh one behind it: the
        // cursor samples the backlog tail per invocation, so the in-flight clear alone would not
        // cover entries published after it started.
        CompletableFuture<Void> repeatedClear = persistentSubscription.clearBacklog();
        assertThat(repeatedClear).isNotDone();

        callbacks.get(0).clearBacklogComplete(null);
        firstClear.get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertThat(callbacks).hasSize(2));
        callbacks.get(1).clearBacklogComplete(null);
        repeatedClear.get(5, TimeUnit.SECONDS);

        // After the queued clear completes, a later clear starts a new one.
        CompletableFuture<Void> retryClear = persistentSubscription.clearBacklog();
        Awaitility.await().untilAsserted(() -> assertThat(callbacks).hasSize(3));
        callbacks.get(2).clearBacklogComplete(null);
        retryClear.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testQueuedClearRunsAfterPredecessorFailure() throws Exception {
        List<AsyncCallbacks.ClearBacklogCallback> callbacks = new ArrayList<>();
        doAnswer(invocation -> {
            callbacks.add(invocation.getArgument(0));
            return null;
        }).when(cursorMock).asyncClearBacklog(any(AsyncCallbacks.ClearBacklogCallback.class), any());

        CompletableFuture<Void> firstClear = persistentSubscription.clearBacklog();
        Awaitility.await().untilAsserted(() -> assertThat(callbacks).hasSize(1));

        CompletableFuture<Void> queuedClear = persistentSubscription.clearBacklog();
        assertThat(queuedClear).isNotDone();

        // The queued clear samples its own backlog tail, so the predecessor's failure must not
        // skip it: the queued caller's backlog is only cleared by its own invocation.
        callbacks.get(0).clearBacklogFailed(new ManagedLedgerException("first clear failed"), null);
        assertThat(firstClear).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().withCauseInstanceOf(ManagedLedgerException.class)
                .withMessageContaining("first clear failed");
        Awaitility.await().untilAsserted(() -> assertThat(callbacks).hasSize(2));

        callbacks.get(1).clearBacklogComplete(null);
        assertThat(queuedClear).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testDispatcherAttachedAfterCleanupStartsIsReleasedWhenClearSettles() throws Exception {
        // A dispatcher enrolled while the cleanup is already running arms its buffering gate,
        // but the completion has already chosen the cleanup path for the dispatcher the clear
        // started on. The settle must release the late dispatcher too, or it stays in buffering
        // mode and its delayed entries are never delivered.
        BrokerService dispatcherBrokerService = pulsarTestContext.getBrokerService();
        DelayedDeliveryTrackerFactory trackerFactory = mock(DelayedDeliveryTrackerFactory.class);
        doReturn(trackerFactory).when(dispatcherBrokerService).getDelayedDeliveryTrackerFactory();
        PersistentTopic dispatcherTopic = mock(PersistentTopic.class);
        doReturn(dispatcherBrokerService).when(dispatcherTopic).getBrokerService();
        doReturn("persistent://public/default/dispatcher-under-clear").when(dispatcherTopic).getName();
        doReturn(true).when(dispatcherTopic).isDelayedDeliveryEnabled();
        doReturn(1000L).when(dispatcherTopic).getDelayedDeliveryTickTimeMillis();
        HierarchyTopicPolicies hierarchyTopicPolicies = mock(HierarchyTopicPolicies.class);
        doReturn(new PolicyHierarchyValue<Integer>()).when(hierarchyTopicPolicies).getMaxConsumersPerSubscription();
        doReturn(hierarchyTopicPolicies).when(dispatcherTopic).getHierarchyTopicPolicies();

        // The tracker clear hands control of the cleanup window to the test.
        DelayedDeliveryTracker tracker = mock(DelayedDeliveryTracker.class);
        CompletableFuture<Void> gatedCleanup = new CompletableFuture<>();
        doReturn(true).when(tracker).addMessage(anyLong(), anyLong(), anyLong());
        doReturn(gatedCleanup).when(tracker).clear();
        doReturn(CompletableFuture.completedFuture(tracker)).when(trackerFactory).newTrackerAsync(any());

        List<PersistentDispatcherMultipleConsumers> sharedDispatchers = new ArrayList<>();
        boolean transactionCoordinatorEnabled = pulsarTestContext.getConfig().isTransactionCoordinatorEnabled();
        try {
            pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(false);
            persistentSubscription = new PersistentSubscription(topic, subName, cursorMock, false) {
                @Override
                protected Dispatcher reuseOrCreateDispatcher(Dispatcher currentDispatcher, Consumer consumer) {
                    if (consumer.subType() == CommandSubscribe.SubType.Shared) {
                        PersistentDispatcherMultipleConsumers dispatcher =
                                new PersistentDispatcherMultipleConsumers(dispatcherTopic, cursorMock, this);
                        sharedDispatchers.add(dispatcher);
                        return dispatcher;
                    }
                    Dispatcher otherTypeDispatcher = mock(Dispatcher.class);
                    doReturn(consumer.subType()).when(otherTypeDispatcher).getType();
                    doReturn(CompletableFuture.completedFuture(null)).when(otherTypeDispatcher).addConsumer(any());
                    doReturn(CompletableFuture.completedFuture(null)).when(otherTypeDispatcher).close();
                    return otherTypeDispatcher;
                }
            };
        } finally {
            pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(transactionCoordinatorEnabled);
        }

        PersistentDispatcherMultipleConsumers initialDispatcher;
        PersistentDispatcherMultipleConsumers lateDispatcher;
        try {
            Consumer firstConsumer = mock(Consumer.class);
            doReturn(CommandSubscribe.SubType.Shared).when(firstConsumer).subType();
            doReturn(mock(PendingAcksMap.class)).when(firstConsumer).getPendingAcks();
            assertThat(persistentSubscription.addConsumer(firstConsumer)).succeedsWithin(5, TimeUnit.SECONDS);
            initialDispatcher = sharedDispatchers.get(0);

            // Give the dispatcher a tracker, so the cleanup waits on the gated tracker clear.
            assertThat(initialDispatcher.trackDelayedDelivery(1, 0,
                    new MessageMetadata().setDeliverAtTime(System.currentTimeMillis() + 10_000))).isTrue();
            Awaitility.await().untilAsserted(() ->
                    assertThat(initialDispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse());

            List<AsyncCallbacks.ClearBacklogCallback> callbacks = new ArrayList<>();
            doAnswer(invocation -> {
                callbacks.add(invocation.getArgument(0));
                return null;
            }).when(cursorMock).asyncClearBacklog(any(AsyncCallbacks.ClearBacklogCallback.class), any());

            CompletableFuture<Void> clearFuture = persistentSubscription.clearBacklog();
            Awaitility.await().untilAsserted(() -> assertThat(callbacks).hasSize(1));

            callbacks.get(0).clearBacklogComplete(null);
            // The cleanup runs on the dispatcher the clear started on and is now waiting on the
            // gated tracker clear: the buffering window is open past this point.
            Awaitility.await().untilAsserted(() -> verify(tracker).clear());

            // A Shared consumer attaching now enrolls a fresh dispatcher. It is armed because the
            // clear is still settling. The dispatcher swap goes through a type change after the
            // current dispatcher lost its consumer.
            initialDispatcher.removeConsumer(firstConsumer);
            Consumer exclusiveConsumer = mock(Consumer.class);
            doReturn(CommandSubscribe.SubType.Exclusive).when(exclusiveConsumer).subType();
            assertThat(persistentSubscription.addConsumer(exclusiveConsumer)).succeedsWithin(5, TimeUnit.SECONDS);
            Consumer lateConsumer = mock(Consumer.class);
            doReturn(CommandSubscribe.SubType.Shared).when(lateConsumer).subType();
            assertThat(persistentSubscription.addConsumer(lateConsumer)).succeedsWithin(5, TimeUnit.SECONDS);
            lateDispatcher = sharedDispatchers.get(1);

            // The late dispatcher buffers delayed entries while the clear is settling...
            long lateDeliverAt = System.currentTimeMillis() + 10_000;
            assertThat(lateDispatcher.trackDelayedDelivery(2, 0,
                    new MessageMetadata().setDeliverAtTime(lateDeliverAt))).isTrue();
            assertThat(lateDispatcher.getDelayedDeliveryTrackerCreatePendingMessages()).isEqualTo(1);

            gatedCleanup.complete(null);
            assertThat(clearFuture).succeedsWithin(5, TimeUnit.SECONDS);

            // ...and the settle releases it: the buffered entry reaches the tracker instead of
            // being dropped. A dispatcher left in buffering mode keeps the entry pending.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(lateDispatcher.getDelayedDeliveryTrackerCreatePendingMessages()).isZero();
                verify(tracker).addMessage(2L, 0L, lateDeliverAt);
            });
        } finally {
            for (PersistentDispatcherMultipleConsumers dispatcher : sharedDispatchers) {
                dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
            }
        }
    }

    @Test
    public void testDispatcherReplacedBeforeCompletionStillRunsDelayedStateCleanup() throws Exception {
        // When the dispatcher is replaced during the cursor clear, the completion must still run
        // the delayed-state cleanup on the enrolled dispatcher: the replaced dispatcher's close
        // leaves the cursor's snapshot properties in place, so skipping the cleanup leaks them.
        BrokerService dispatcherBrokerService = pulsarTestContext.getBrokerService();
        DelayedDeliveryTrackerFactory trackerFactory = mock(DelayedDeliveryTrackerFactory.class);
        doReturn(trackerFactory).when(dispatcherBrokerService).getDelayedDeliveryTrackerFactory();
        PersistentTopic dispatcherTopic = mock(PersistentTopic.class);
        doReturn(dispatcherBrokerService).when(dispatcherTopic).getBrokerService();
        doReturn("persistent://public/default/dispatcher-under-replacement").when(dispatcherTopic).getName();
        doReturn(true).when(dispatcherTopic).isDelayedDeliveryEnabled();
        doReturn(1000L).when(dispatcherTopic).getDelayedDeliveryTickTimeMillis();
        HierarchyTopicPolicies hierarchyTopicPolicies = mock(HierarchyTopicPolicies.class);
        doReturn(new PolicyHierarchyValue<Integer>()).when(hierarchyTopicPolicies).getMaxConsumersPerSubscription();
        doReturn(hierarchyTopicPolicies).when(dispatcherTopic).getHierarchyTopicPolicies();

        List<PersistentDispatcherMultipleConsumers> sharedDispatchers = new ArrayList<>();
        boolean transactionCoordinatorEnabled = pulsarTestContext.getConfig().isTransactionCoordinatorEnabled();
        try {
            pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(false);
            persistentSubscription = new PersistentSubscription(topic, subName, cursorMock, false) {
                @Override
                protected Dispatcher reuseOrCreateDispatcher(Dispatcher currentDispatcher, Consumer consumer) {
                    if (consumer.subType() == CommandSubscribe.SubType.Shared) {
                        PersistentDispatcherMultipleConsumers dispatcher = spy(
                                new PersistentDispatcherMultipleConsumers(dispatcherTopic, cursorMock, this));
                        sharedDispatchers.add(dispatcher);
                        return dispatcher;
                    }
                    Dispatcher otherTypeDispatcher = mock(Dispatcher.class);
                    doReturn(consumer.subType()).when(otherTypeDispatcher).getType();
                    doReturn(CompletableFuture.completedFuture(null)).when(otherTypeDispatcher).addConsumer(any());
                    doReturn(CompletableFuture.completedFuture(null)).when(otherTypeDispatcher).close();
                    return otherTypeDispatcher;
                }
            };
        } finally {
            pulsarTestContext.getConfig().setTransactionCoordinatorEnabled(transactionCoordinatorEnabled);
        }

        try {
            Consumer firstConsumer = mock(Consumer.class);
            doReturn(CommandSubscribe.SubType.Shared).when(firstConsumer).subType();
            doReturn(mock(PendingAcksMap.class)).when(firstConsumer).getPendingAcks();
            assertThat(persistentSubscription.addConsumer(firstConsumer)).succeedsWithin(5, TimeUnit.SECONDS);
            PersistentDispatcherMultipleConsumers initialDispatcher = sharedDispatchers.get(0);

            List<AsyncCallbacks.ClearBacklogCallback> callbacks = new ArrayList<>();
            doAnswer(invocation -> {
                callbacks.add(invocation.getArgument(0));
                return null;
            }).when(cursorMock).asyncClearBacklog(any(AsyncCallbacks.ClearBacklogCallback.class), any());

            CompletableFuture<Void> clearFuture = persistentSubscription.clearBacklog();
            Awaitility.await().untilAsserted(() -> assertThat(callbacks).hasSize(1));

            // Replace the dispatcher the clear started on before the cursor callback runs.
            initialDispatcher.removeConsumer(firstConsumer);
            Consumer exclusiveConsumer = mock(Consumer.class);
            doReturn(CommandSubscribe.SubType.Exclusive).when(exclusiveConsumer).subType();
            assertThat(persistentSubscription.addConsumer(exclusiveConsumer)).succeedsWithin(5, TimeUnit.SECONDS);
            Consumer replacementConsumer = mock(Consumer.class);
            doReturn(CommandSubscribe.SubType.Shared).when(replacementConsumer).subType();
            doReturn(mock(PendingAcksMap.class)).when(replacementConsumer).getPendingAcks();
            assertThat(persistentSubscription.addConsumer(replacementConsumer)).succeedsWithin(5, TimeUnit.SECONDS);
            PersistentDispatcherMultipleConsumers replacementDispatcher = sharedDispatchers.get(1);

            callbacks.get(0).clearBacklogComplete(null);
            assertThat(clearFuture).succeedsWithin(5, TimeUnit.SECONDS);

            // The cleanup ran on the enrolled replacement, not just a buffer release.
            verify(replacementDispatcher).clearDelayedMessagesAfterBacklogClear();
        } finally {
            for (PersistentDispatcherMultipleConsumers dispatcher : sharedDispatchers) {
                dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
            }
        }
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
    @SuppressWarnings("unchecked")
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
        persistentSubscription.acknowledgeMessageAsync(positionList, AckType.Individual, Collections.emptyMap()).join();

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
    @SuppressWarnings("unchecked")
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
        persistentSubscription.acknowledgeMessageAsync(positionList, AckType.Individual, Collections.emptyMap()).join();

        // `acknowledgeMessageAsync` should update cursor last active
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
    public void testResetCursorHandlesTimestampLookupStartupFailure() {
        RuntimeException failure = new RejectedExecutionException("lookup rejected");
        doThrow(failure).when(ledgerMock).getLedgersInfo();

        assertThat(persistentSubscription.resetCursor(100L)).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().havingCause().withCause(failure);
        assertResetCanRetry();
    }

    @Test
    public void testResetCursorHandlesTimestampLookupCallbackFailure() {
        RuntimeException failure = new IllegalStateException("first position unavailable");
        doThrow(failure).when(cursorMock).getFirstPosition();
        CompletableFuture<Void> lookup = new CompletableFuture<>();
        mockTimestampLookup((callback, ctx) -> lookup.thenRun(() -> callback.findEntryComplete(null, ctx)));

        CompletableFuture<Void> reset = persistentSubscription.resetCursor(100L);
        assertThat(reset).isNotDone();
        lookup.complete(null);
        assertThat(reset).failsWithin(5, TimeUnit.SECONDS).withThrowableThat().havingCause().withCause(failure);
        assertResetCanRetry();
    }

    @Test
    public void testResetCursorLogsMissingTimestampPositionWithoutStackTrace() throws Exception {
        mockTimestampLookup((callback, ctx) -> callback.findEntryComplete(null, ctx));
        doReturn(null).when(cursorMock).getFirstPosition();

        try (TestLogAppender appender = TestLogAppender.create(PersistentSubscription.class)) {
            assertThat(persistentSubscription.resetCursor(100L)).failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableThat()
                    .withCauseInstanceOf(BrokerServiceException.SubscriptionInvalidCursorPosition.class);
            LogEvent failure = resetFailureLog(appender);
            assertThat(failure.getLevel()).isEqualTo(Level.WARN);
            assertThat(failure.getThrown()).isNull();
        }
        assertResetCanRetry();
    }

    @Test
    public void testResetCursorLogsConcurrentFindWithoutStackTrace() throws Exception {
        mockTimestampLookup((callback, ctx) -> callback.findEntryFailed(
                new ManagedLedgerException.ConcurrentFindCursorPositionException("find in progress"),
                Optional.empty(), ctx));

        var logger = LogManager.getLogger(PersistentSubscription.class);
        Level previousLevel = logger.getLevel();
        Configurator.setLevel(logger.getName(), Level.DEBUG);
        try (TestLogAppender appender = TestLogAppender.create(PersistentSubscription.class)) {
            assertThat(persistentSubscription.resetCursor(100L)).failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableThat().withCauseInstanceOf(BrokerServiceException.SubscriptionBusyException.class);
            LogEvent failure = resetFailureLog(appender);
            assertThat(failure.getLevel()).isEqualTo(Level.DEBUG);
            assertThat(failure.getThrown()).isNull();
        } finally {
            Configurator.setLevel(logger.getName(), previousLevel);
        }
        assertResetCanRetry();
    }

    @Test
    public void testResetCursorLogsPersistenceFailureWithStackTrace() throws Exception {
        mockTimestampLookup((callback, ctx) -> callback.findEntryComplete(PositionFactory.create(1, 19), ctx));
        // ManagedCursorImpl reports a failed mark-delete write as an invalid cursor position.
        doAnswer(invocation -> {
            AsyncCallbacks.ResetCursorCallback callback = invocation.getArgument(2);
            callback.resetFailed(new ManagedLedgerException.InvalidCursorPositionException("write failed"), null);
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        try (TestLogAppender appender = TestLogAppender.create(PersistentSubscription.class)) {
            assertThat(persistentSubscription.resetCursor(100L)).failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableThat()
                    .withCauseInstanceOf(BrokerServiceException.SubscriptionInvalidCursorPosition.class);
            LogEvent failure = resetFailureLog(appender);
            assertThat(failure.getLevel()).isEqualTo(Level.ERROR);
            assertThat(failure.getThrown()).hasRootCauseMessage("write failed");
        }
        assertResetCanRetry();
    }

    private void mockTimestampLookup(BiConsumer<AsyncCallbacks.FindEntryCallback, Object> lookup) {
        doReturn(Collections.emptyNavigableMap()).when(ledgerMock).getLedgersInfo();
        doAnswer(invocation -> {
            lookup.accept(invocation.getArgument(4), invocation.getArgument(5));
            return null;
        }).when(cursorMock).asyncFindNewestMatching(any(), any(), any(), any(), any(), any(), anyBoolean());
    }

    private static LogEvent resetFailureLog(TestLogAppender appender) {
        List<LogEvent> failures = appender.getEvents().stream()
                .filter(event -> event.getLoggerName().equals(PersistentSubscription.class.getName()))
                .filter(event -> event.getMessage().getFormattedMessage().contains("Error while resetting cursor"))
                .toList();
        assertThat(failures).hasSize(1);
        return failures.get(0);
    }

    private void assertResetCanRetry() {
        completeCursorResets();
        assertThat(persistentSubscription.resetCursor(PositionFactory.create(1, 30)))
                .succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testResetCursorCompletionPreservesConcurrentCloseFence() throws Exception {
        CompletableFuture<AsyncCallbacks.ResetCursorCallback> pending = new CompletableFuture<>();
        doAnswer(invocation -> {
            pending.complete(invocation.getArgument(2));
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        Position target = PositionFactory.create(1, 20);
        CompletableFuture<Void> reset = persistentSubscription.resetCursor(target);
        AsyncCallbacks.ResetCursorCallback callback = pending.get(5, TimeUnit.SECONDS);
        assertThat(reset).isNotDone();
        assertThat(persistentSubscription.close(false, Optional.empty())).succeedsWithin(5, TimeUnit.SECONDS);

        callback.resetComplete(null);
        assertThat(reset).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(persistentSubscription.resetCursor(target)).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().withCauseInstanceOf(BrokerServiceException.SubscriptionBusyException.class);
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
            var handle = handles.constructed().get(0);
            var replay = new CompletableFuture<PendingAckHandle>();
            doReturn(replay).when(handle).pendingAckHandleFuture();
            var failure = new IllegalStateException("Failed to rebuild pending acks");
            doThrow(failure).doNothing().when(handle).rebuildIndividualAckPositionsAfterReset();

            Position target = PositionFactory.create(1, 20);
            CompletableFuture<Void> reset = subscription.resetCursor(target);
            verify(cursorMock, never()).asyncResetCursor(any(), anyBoolean(), any());
            replay.complete(handle);
            verify(cursorMock).asyncResetCursor(any(), anyBoolean(), any());
            assertThat(reset).isNotDone();
            persisted.complete(null);

            assertThatThrownBy(() -> reset.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            assertThat(subscription.resetCursor(target)).succeedsWithin(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testResetCursorWhenResumeReadRejected() throws Exception {
        topic.getHierarchyTopicPolicies().getDispatcherPauseOnAckStatePersistentEnabled().updateBrokerValue(true);
        var dispatcher = new PersistentDispatcherMultipleConsumers(topic, cursorMock, persistentSubscription);
        persistentSubscription.dispatcher = dispatcher;
        doReturn(false).when(cursorMock).isCursorDataFullyPersistable();
        dispatcher.afterAckMessages(null, null);
        assertThat(dispatcher.checkAndResumeIfPaused()).isFalse();

        CompletableFuture<Void> persisted = new CompletableFuture<>();
        doAnswer(invocation -> {
            AsyncCallbacks.ResetCursorCallback callback = invocation.getArgument(2);
            persisted.thenRun(() -> callback.resetComplete(null));
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        Position target = PositionFactory.create(1, 20);
        CompletableFuture<Void> reset = persistentSubscription.resetCursor(target);
        assertThat(reset).isNotDone();
        // Reset clears the individual ACKs, allowing the paused dispatcher to resume reads.
        doReturn(true).when(cursorMock).isCursorDataFullyPersistable();
        rejectDispatcherReads();
        persisted.complete(null);

        assertThat(reset).failsWithin(5, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .withCauseInstanceOf(RejectedExecutionException.class);
        assertThat(persistentSubscription.resetCursor(target)).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testResetCursorWhenRedeliveryReadRejectedOnDisconnect() throws Exception {
        var dispatcher = new PersistentDispatcherMultipleConsumers(topic, cursorMock, persistentSubscription);
        persistentSubscription.dispatcher = dispatcher;
        for (int i = 0; i < 2; i++) {
            Consumer consumer = new Consumer(persistentSubscription, CommandSubscribe.SubType.Shared, successTopicName,
                    i, 0, "c" + i, true, mock(TransportCnx.class), "app", Map.of(), false, null, null, 0);
            dispatcher.addConsumer(consumer).get(5, TimeUnit.SECONDS);
            // Removing the first consumer schedules its unacked message for the remaining consumer.
            consumer.getPendingAcks().addPendingAckIfAllowed(1, 51 + i, 1, 0);
        }

        doReturn(Collections.emptyNavigableMap()).when(ledgerMock).getLedgersInfo();
        CompletableFuture<Void> lookup = new CompletableFuture<>();
        doAnswer(invocation -> {
            AsyncCallbacks.FindEntryCallback callback = invocation.getArgument(4);
            Object context = invocation.getArgument(5);
            lookup.thenRun(() -> callback.findEntryComplete(PositionFactory.create(1, 20), context));
            return null;
        }).when(cursorMock).asyncFindNewestMatching(any(), any(), any(), any(), any(), any(), anyBoolean());

        CompletableFuture<Void> reset = persistentSubscription.resetCursor(100L);
        assertThat(reset).isNotDone();
        rejectDispatcherReads();
        lookup.complete(null);

        assertThat(reset).failsWithin(5, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(BrokerServiceException.SubscriptionBusyException.class);
        assertThat(dispatcher.getConsumers()).hasSize(1);
        verify(cursorMock, never()).asyncResetCursor(any(), anyBoolean(), any());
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

    private void rejectDispatcherReads() throws InterruptedException {
        var loop = new DefaultEventLoop();
        loop.shutdownGracefully(0, 5, TimeUnit.SECONDS).sync();
        doReturn(loop).when(pulsarTestContext.getBrokerService()).executor();
    }

    @Test
    public void testResetCursorFailsBusyWhenDisconnectFails() throws Exception {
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
        doReturn(FutureUtil.failedFuture(new RuntimeException("disconnect failed")))
                .when(testDispatcher).disconnectActiveConsumers(true);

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
        assertThat(persistentSubscription.addConsumer(firstConsumer)).succeedsWithin(5, TimeUnit.SECONDS);

        List<AsyncCallbacks.ResetCursorCallback> resetCallbacks = new ArrayList<>();
        doAnswer(invocation -> {
            resetCallbacks.add(invocation.getArgument(2));
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        CompletableFuture<Void> resetFuture = persistentSubscription.resetCursor(PositionFactory.create(1, 20));

        // A failed disconnect must fail the reset as SubscriptionBusyException (HTTP 412) instead of
        // being downgraded to a delayed-state cleanup warning that lets the reset proceed.
        assertThat(resetFuture).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(BrokerServiceException.SubscriptionBusyException.class);
        verify(cursorMock, never()).asyncResetCursor(any(), anyBoolean(), any());

        // The subscription is not fenced after the failure: a later reset with a successful
        // disconnect proceeds to the cursor reset.
        doReturn(CompletableFuture.completedFuture(null)).when(testDispatcher).disconnectActiveConsumers(true);
        CompletableFuture<Void> retryFuture = persistentSubscription.resetCursor(PositionFactory.create(1, 20));
        Awaitility.await().untilAsserted(() -> assertThat(resetCallbacks).hasSize(1));
        resetCallbacks.get(0).resetComplete(null);
        assertThat(retryFuture).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testResetCursorCleansResidualSnapshotsWhenDelayedDeliveryDisabled() throws Exception {
        // A bucket cursor property can predate a delayed-delivery policy change: disabling the
        // policy does not remove the state created while it was enabled. A reset without a
        // dispatcher must still clean the residual snapshots.
        BrokerService brokerService = pulsarTestContext.getBrokerService();
        BucketDelayedDeliveryTrackerFactory bucketFactory = mock(BucketDelayedDeliveryTrackerFactory.class);
        doReturn(bucketFactory).when(brokerService).getDelayedDeliveryTrackerFactory();
        doReturn(CompletableFuture.completedFuture(null)).when(bucketFactory).cleanResidualSnapshots(cursorMock);

        topic.getHierarchyTopicPolicies().getDelayedDeliveryEnabled().updateBrokerValue(false);
        assertThat(topic.isDelayedDeliveryEnabled()).isFalse();

        CompletableFuture<AsyncCallbacks.ResetCursorCallback> resetCallback = new CompletableFuture<>();
        doAnswer(invocation -> {
            resetCallback.complete(invocation.getArgument(2));
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        CompletableFuture<Void> resetFuture = persistentSubscription.resetCursor(PositionFactory.create(1, 20));
        Awaitility.await().untilAsserted(() -> assertThat(resetCallback).isCompleted());
        resetCallback.join().resetComplete(null);
        assertThat(resetFuture).succeedsWithin(5, TimeUnit.SECONDS);

        verify(bucketFactory).cleanResidualSnapshots(cursorMock);
    }

    @Test
    public void testRepeatedResetFailsBusyWhileInProgressThenSucceeds() throws Exception {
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
        doReturn(CompletableFuture.completedFuture(null))
                .when(testDispatcher).disconnectActiveConsumers(true);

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
        assertThat(persistentSubscription.addConsumer(firstConsumer)).succeedsWithin(5, TimeUnit.SECONDS);

        List<AsyncCallbacks.ResetCursorCallback> resetCallbacks = new ArrayList<>();
        doAnswer(invocation -> {
            resetCallbacks.add(invocation.getArgument(2));
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        CompletableFuture<Void> firstReset = persistentSubscription.resetCursor(PositionFactory.create(1, 20));
        Awaitility.await().untilAsserted(() -> assertThat(resetCallbacks).hasSize(1));

        // While the first reset is fenced, a repeated reset must fail busy instead of racing it.
        CompletableFuture<Void> repeatedReset = persistentSubscription.resetCursor(PositionFactory.create(2, 20));
        assertThat(repeatedReset).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(BrokerServiceException.SubscriptionBusyException.class);

        resetCallbacks.get(0).resetComplete(null);
        assertThat(firstReset).succeedsWithin(5, TimeUnit.SECONDS);

        // After the first reset completes, a later reset can proceed.
        CompletableFuture<Void> retryReset = persistentSubscription.resetCursor(PositionFactory.create(3, 20));
        Awaitility.await().untilAsserted(() -> assertThat(resetCallbacks).hasSize(2));
        resetCallbacks.get(1).resetComplete(null);
        assertThat(retryReset).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testClosedPendingAckHandleReplacedOnlyWhenBackInService() throws Exception {
        PersistentTopic topicSpy = spy(topic);
        persistentSubscription = new PersistentSubscription(topicSpy, subName, cursorMock, false);
        PendingAckHandle closedHandle = persistentSubscription.getPendingAckHandle();
        persistentSubscription.close(true, Optional.empty()).get(5, TimeUnit.SECONDS);

        doReturn(true).when(topicSpy).isClosingOrDeleting();
        persistentSubscription.resumeAfterFence();
        assertThat(persistentSubscription.getPendingAckHandle()).as("handle while the topic is closing")
                .isSameAs(closedHandle);

        doReturn(false).when(topicSpy).isClosingOrDeleting();
        doReturn(true).when(topicSpy).isTransferring();
        persistentSubscription.resumeAfterFence();
        assertThat(persistentSubscription.getPendingAckHandle()).as("handle after a failed transfer")
                .isSameAs(closedHandle);

        doReturn(false).when(topicSpy).isTransferring();
        persistentSubscription.resumeAfterFence();
        PendingAckHandle newHandle = persistentSubscription.getPendingAckHandle();
        assertThat(newHandle).as("handle once the topic is back in service").isNotSameAs(closedHandle);

        persistentSubscription.resumeAfterFence();
        assertThat(persistentSubscription.getPendingAckHandle()).as("handle that is not closed").isSameAs(newHandle);
    }

    @DataProvider(name = "forceDeletion")
    public Object[][] forceDeletion() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "forceDeletion")
    public void testClosedPendingAckHandleNotReplacedDuringDeletion(boolean force) throws Exception {
        CompletableFuture<Void> firstUnsubscribe = new CompletableFuture<>();
        CompletableFuture<Void> secondUnsubscribe = new CompletableFuture<>();
        // Without a store, the handle closes at once and the deletions reach unsubscribe in the order they started.
        TransactionPendingAckStoreProvider provider = mockPendingAckStoreProvider();
        doReturn(CompletableFuture.completedFuture(false)).when(provider).checkInitializedBefore(any());
        PersistentTopic topicSpy = spy(topic);
        doReturn(firstUnsubscribe, secondUnsubscribe).when(topicSpy).unsubscribe(eq(subName), any());
        persistentSubscription = new PersistentSubscription(topicSpy, subName, cursorMock, false);
        PendingAckHandle closedHandle = persistentSubscription.getPendingAckHandle();
        CompletableFuture<Void> firstDeletion = deleteSubscription(force);
        CompletableFuture<Void> secondDeletion = deleteSubscription(force);

        // A close of the topic fails while the subscription is being deleted.
        persistentSubscription.close(true, Optional.empty()).get(5, TimeUnit.SECONDS);
        persistentSubscription.resumeAfterFence();
        assertThat(persistentSubscription.getPendingAckHandle()).as("handle during the deletions")
                .isSameAs(closedHandle);

        secondUnsubscribe.completeExceptionally(new RuntimeException("injected failure"));
        assertThat(secondDeletion).failsWithin(5, TimeUnit.SECONDS);
        assertThat(persistentSubscription.getPendingAckHandle()).as("handle while one deletion is still in progress")
                .isSameAs(closedHandle);

        firstUnsubscribe.completeExceptionally(new RuntimeException("injected failure"));
        assertThat(firstDeletion).failsWithin(5, TimeUnit.SECONDS);
        assertThat(persistentSubscription.getPendingAckHandle()).as("handle after both deletions failed")
                .isNotSameAs(closedHandle);
    }

    private CompletableFuture<Void> deleteSubscription(boolean force) {
        return force ? persistentSubscription.deleteForcefully() : persistentSubscription.delete();
    }

    @Test
    public void testClosedPendingAckHandleNotReplacedDuringCursorReset() throws Exception {
        CompletableFuture<Boolean> closedHandleInit = new CompletableFuture<>();
        TransactionPendingAckStoreProvider provider = mockPendingAckStoreProvider();
        // The handle that replaces the closed one never finishes its recovery here.
        doReturn(closedHandleInit, new CompletableFuture<Boolean>()).when(provider).checkInitializedBefore(any());
        persistentSubscription = new PersistentSubscription(topic, subName, cursorMock, false);
        PendingAckHandle closedHandle = persistentSubscription.getPendingAckHandle();
        CompletableFuture<AsyncCallbacks.ResetCursorCallback> cursorReset = new CompletableFuture<>();
        doAnswer(invocation -> {
            cursorReset.complete(invocation.getArgument(2));
            return null;
        }).when(cursorMock).asyncResetCursor(any(), anyBoolean(), any());

        // A close of the topic fails while a reset waits for the handle to recover.
        CompletableFuture<Void> reset = persistentSubscription.resetCursor(PositionFactory.create(1, 20));
        persistentSubscription.close(true, Optional.empty()).get(5, TimeUnit.SECONDS);
        persistentSubscription.resumeAfterFence();

        closedHandleInit.complete(false);
        assertThat(cursorReset).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(persistentSubscription.getPendingAckHandle()).as("handle while the cursor is being reset")
                .isSameAs(closedHandle);

        cursorReset.join().resetComplete(null);
        assertThat(reset).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(persistentSubscription.getPendingAckHandle()).as("handle after the reset")
                .isNotSameAs(closedHandle);
    }

    @Test
    public void testConsumerRejectedUntilClosedPendingAckHandleReplaced() throws Exception {
        TransactionPendingAckStoreProvider provider = mockPendingAckStoreProvider();
        doReturn(CompletableFuture.completedFuture(false)).when(provider).checkInitializedBefore(any());
        PersistentTopic topicSpy = spy(topic);
        Dispatcher testDispatcher = createSubscriptionWithMockedDispatcher(topicSpy);

        // The subscription resumes before the topic does, as when its own close fails.
        persistentSubscription.close(true, Optional.empty()).get(5, TimeUnit.SECONDS);
        doReturn(true).when(topicSpy).isClosingOrDeleting();
        persistentSubscription.resumeAfterFence();
        doReturn(false).when(topicSpy).isClosingOrDeleting();
        assertThat(persistentSubscription.addConsumer(consumerMock)).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().withCauseInstanceOf(SubscriptionFencedException.class);
        verify(testDispatcher, never()).addConsumer(any());

        // After a failed transfer, the handle is not replaced and consumers can still connect.
        doReturn(true).when(topicSpy).isTransferring();
        assertThat(persistentSubscription.addConsumer(consumerMock)).succeedsWithin(5, TimeUnit.SECONDS);
        verify(testDispatcher).addConsumer(consumerMock);
        doReturn(false).when(topicSpy).isTransferring();

        persistentSubscription.resumeAfterFence();
        assertThat(persistentSubscription.addConsumer(consumerMock)).succeedsWithin(5, TimeUnit.SECONDS);
        verify(testDispatcher, times(2)).addConsumer(consumerMock);
    }

    @DataProvider(name = "closedHandleHasStore")
    public Object[][] closedHandleHasStore() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "closedHandleHasStore")
    public void testConsumerWaitsForReplacedPendingAckHandle(boolean hasStore) throws Exception {
        CompletableFuture<Boolean> closedHandleInit = new CompletableFuture<>();
        CompletableFuture<Boolean> newHandleInit = new CompletableFuture<>();
        TransactionPendingAckStoreProvider provider = mockPendingAckStoreProvider();
        doReturn(closedHandleInit, newHandleInit).when(provider).checkInitializedBefore(any());
        Dispatcher testDispatcher = createSubscriptionWithMockedDispatcher(topic);

        // The consumer waits for a handle that is closed and replaced before it has recovered.
        CompletableFuture<Void> consumerAdded = persistentSubscription.addConsumer(consumerMock);
        PendingAckHandle closedHandle = persistentSubscription.getPendingAckHandle();
        persistentSubscription.close(true, Optional.empty()).get(5, TimeUnit.SECONDS);
        persistentSubscription.resumeAfterFence();
        closedHandleInit.complete(hasStore);
        assertThat(closedHandle.pendingAckHandleFuture()).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(persistentSubscription.getPendingAckHandle().pendingAckHandleFuture()).isNotDone();
        verify(testDispatcher, never()).addConsumer(any());

        newHandleInit.complete(false);
        assertThat(consumerAdded).succeedsWithin(5, TimeUnit.SECONDS);
        verify(testDispatcher).addConsumer(consumerMock);
    }

    private TransactionPendingAckStoreProvider mockPendingAckStoreProvider() {
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        doReturn(provider).when(pulsarTestContext.getPulsarService()).getTransactionPendingAckStoreProvider();
        return provider;
    }

    private Dispatcher createSubscriptionWithMockedDispatcher(PersistentTopic persistentTopic) {
        Dispatcher testDispatcher = mock(Dispatcher.class);
        doReturn(CompletableFuture.completedFuture(null)).when(testDispatcher).addConsumer(any());
        persistentSubscription = new PersistentSubscription(persistentTopic, subName, cursorMock, false) {
            @Override
            protected Dispatcher reuseOrCreateDispatcher(Dispatcher currentDispatcher, Consumer consumer) {
                return testDispatcher;
            }
        };
        doReturn(SubType.Exclusive).when(consumerMock).subType();
        return testDispatcher;
    }
}
