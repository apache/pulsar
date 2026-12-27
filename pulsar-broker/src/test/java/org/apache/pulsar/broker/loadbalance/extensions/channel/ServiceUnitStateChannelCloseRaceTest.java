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
package org.apache.pulsar.broker.loadbalance.extensions.channel;

import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Owned;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Splitting;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewBase.INVALID_STATE_ERROR_MSG;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LeaderBroker;
import org.apache.pulsar.broker.loadbalance.LeaderElectionService;
import org.apache.pulsar.broker.loadbalance.extensions.BrokerRegistry;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.loadbalance.extensions.models.Split;
import org.apache.pulsar.broker.loadbalance.extensions.models.Unload;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.TableView;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreTableView;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ServiceUnitStateChannelCloseRaceTest {

    private static final String BROKER_ID = "broker-1:8080";
    private static final String BUNDLE = "public/default/0x00000000_0xffffffff";

    private static void assertFailedWith(CompletableFuture<?> future, Class<? extends Throwable> causeType) {
        assertThat(future).isCompletedExceptionally();
        assertThatThrownBy(future::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(causeType);
    }

    private static void assertFailedWithCause(CompletableFuture<?> future, Throwable expectedCause) {
        assertThat(future).isCompletedExceptionally();
        assertThatThrownBy(future::join)
                .isInstanceOf(CompletionException.class)
                .hasCause(expectedCause);
    }

    private PulsarService mockPulsarService() throws Exception {
        PulsarService pulsar = mock(PulsarService.class);
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setClusterName("test-cluster");
        when(pulsar.getConfig()).thenReturn(conf);
        when(pulsar.getConfiguration()).thenReturn(conf);
        when(pulsar.getBrokerId()).thenReturn(BROKER_ID);
        when(pulsar.getAdvertisedAddress()).thenReturn(BROKER_ID);

        MetadataStoreExtended metadataStore = mock(MetadataStoreExtended.class);
        when(metadataStore.registerCancellableSessionListener(any())).thenReturn(() -> { });
        when(pulsar.getLocalMetadataStore()).thenReturn(metadataStore);

        PulsarResources resources = mock(PulsarResources.class);
        TenantResources tenantResources = mock(TenantResources.class);
        NamespaceResources namespaceResources = mock(NamespaceResources.class);
        when(resources.getTenantResources()).thenReturn(tenantResources);
        when(resources.getNamespaceResources()).thenReturn(namespaceResources);
        when(tenantResources.tenantExists(anyString())).thenReturn(false);
        when(namespaceResources.namespaceExists(any(NamespaceName.class))).thenReturn(false);
        when(pulsar.getPulsarResources()).thenReturn(resources);
        return pulsar;
    }

    private ServiceUnitStateChannelImpl newEnabledChannelWithoutBackingComponents() throws Exception {
        ServiceUnitStateChannelImpl channel = new ServiceUnitStateChannelImpl(mockPulsarService());
        // Simulates the window where a caller passes validateChannelState(...) just before close() clears
        // leaderElectionService, tableview, and brokerRegistry to null.
        channel.enable();
        return channel;
    }

    @Test
    public void testGetChannelOwnerAsyncDoesNotThrowNpeWhenLeaderElectionServiceCleared() throws Exception {
        ServiceUnitStateChannelImpl channel = newEnabledChannelWithoutBackingComponents();

        assertFailedWith(channel.getChannelOwnerAsync(), IllegalStateException.class);
        assertFailedWith(channel.isChannelOwnerAsync(), IllegalStateException.class);
    }

    @Test
    public void testChannelOperationsDoNotThrowNpeWhenTableViewCleared() throws Exception {
        ServiceUnitStateChannelImpl channel = newEnabledChannelWithoutBackingComponents();

        assertFailedWith(channel.getOwnerAsync(BUNDLE), IllegalStateException.class);
        assertThat(channel.getAssigned(BUNDLE)).isEmpty();
        assertFailedWith(channel.publishAssignEventAsync(BUNDLE, BROKER_ID), IllegalStateException.class);

        Unload unload = new Unload(BROKER_ID, BUNDLE, Optional.empty());
        assertFailedWith(channel.publishUnloadEventAsync(unload), IllegalStateException.class);

        Split split = new Split(BUNDLE, BROKER_ID, Map.of(
                "0x00000000_0x7fffffff", Optional.empty(),
                "0x7fffffff_0xffffffff", Optional.empty()));
        assertFailedWith(channel.publishSplitEventAsync(split), IllegalStateException.class);

        assertThatThrownBy(channel::getOwnershipEntrySet)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(channel::getOwnedServiceUnits)
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testGetOwnerAsyncDoesNotThrowNpeWhenBrokerRegistryCleared() throws Exception {
        ServiceUnitStateChannelImpl channel = newEnabledChannelWithoutBackingComponents();
        ServiceUnitStateTableView tableView = mock(ServiceUnitStateTableView.class);
        when(tableView.get(BUNDLE)).thenReturn(new ServiceUnitStateData(Owned, BROKER_ID, 1));
        channel.setTableView(tableView);

        assertFailedWith(channel.getOwnerAsync(BUNDLE), IllegalStateException.class);
        assertThat(channel.ownerLookUpCounters.get(Owned).getTotal().get()).isEqualTo(1);
        assertThat(channel.ownerLookUpCounters.get(Owned).getFailure().get()).isEqualTo(1);
    }

    @Test
    public void testAsyncMethodsDoNotThrowSynchronouslyWhenTableViewIsClosed() throws Exception {
        ServiceUnitStateChannelImpl channel = newEnabledChannelWithoutBackingComponents();
        ServiceUnitStateTableView tableView = mock(ServiceUnitStateTableView.class);
        IllegalStateException tableViewClosed = new IllegalStateException(INVALID_STATE_ERROR_MSG);
        when(tableView.get(BUNDLE)).thenThrow(tableViewClosed);
        channel.setTableView(tableView);

        assertFailedWithCause(channel.getOwnerAsync(BUNDLE), tableViewClosed);

        Unload unload = new Unload(BROKER_ID, BUNDLE, Optional.empty());
        assertFailedWithCause(channel.publishUnloadEventAsync(unload), tableViewClosed);

        Split split = new Split(BUNDLE, BROKER_ID, Map.of(
                "0x00000000_0x7fffffff", Optional.empty(),
                "0x7fffffff_0xffffffff", Optional.empty()));
        assertFailedWithCause(channel.publishSplitEventAsync(split), tableViewClosed);
    }

    @Test
    public void testUnloadFailsWhenChannelClosesBetweenVersionReadAndPublish() throws Exception {
        ServiceUnitStateChannelImpl channel = newEnabledChannelWithoutBackingComponents();
        ServiceUnitStateTableView tableView = mock(ServiceUnitStateTableView.class);
        when(tableView.get(BUNDLE)).thenAnswer(invocation -> {
            channel.close();
            return new ServiceUnitStateData(Owned, BROKER_ID, 1);
        });
        channel.setTableView(tableView);

        Unload unload = new Unload(BROKER_ID, BUNDLE, Optional.empty());
        assertFailedWith(channel.publishUnloadEventAsync(unload), IllegalStateException.class);
        verify(tableView).get(BUNDLE);
    }

    @Test
    public void testGetAssignedReturnsEmptyWhenChannelClosesDuringTableViewLookup() throws Exception {
        ServiceUnitStateChannelImpl channel = newEnabledChannelWithoutBackingComponents();
        ServiceUnitStateTableView tableView = mock(ServiceUnitStateTableView.class);
        when(tableView.get(BUNDLE)).thenAnswer(invocation -> {
            channel.close();
            throw new IllegalStateException(INVALID_STATE_ERROR_MSG);
        });
        channel.setTableView(tableView);

        assertThat(channel.getAssigned(BUNDLE))
                .as("getAssigned should return empty when channel closes concurrently")
                .isEmpty();
    }

    @Test
    public void testSplitFailsWhenTableViewClearedBeforeOwnChildBundlesOrParentDelete() throws Exception {
        PulsarService pulsar = mockPulsarService();
        BrokerService brokerService = mock(BrokerService.class);
        when(pulsar.getBrokerService()).thenReturn(brokerService);

        NamespaceService namespaceService = mock(NamespaceService.class);
        NamespaceBundleFactory bundleFactory = mock(NamespaceBundleFactory.class);
        NamespaceBundleSplitAlgorithm splitAlgorithm = mock(NamespaceBundleSplitAlgorithm.class);
        NamespaceName ns = NamespaceName.get("public/default");
        NamespaceBundle parentBundle = mock(NamespaceBundle.class);
        when(parentBundle.toString()).thenReturn(BUNDLE);
        when(parentBundle.getNamespaceObject()).thenReturn(ns);
        NamespaceBundle childBundle = mock(NamespaceBundle.class);
        when(childBundle.toString()).thenReturn("public/default/0x00000000_0x7fffffff");

        ServiceUnitStateData parentData = new ServiceUnitStateData(Splitting, null, BROKER_ID, 1);

        // Case 1: ownChildBundles sees tableview == null; must fail completionFuture instead of throwing synchronously.
        ServiceUnitStateChannelImpl channelWithoutView = new ServiceUnitStateChannelImpl(pulsar);
        channelWithoutView.enable();
        CompletableFuture<Void> ownChildFailure = new CompletableFuture<>();
        channelWithoutView.splitServiceUnitOnceAndRetry(namespaceService, bundleFactory, splitAlgorithm,
                parentBundle, List.of(childBundle), List.of(), parentData, new AtomicInteger(0),
                System.nanoTime(), ownChildFailure);
        assertFailedWith(ownChildFailure, ServiceUnitNotReadyException.class);
        verify(namespaceService, never()).onNamespaceBundleSplit(parentBundle);

        // Case 2: close() clears tableview right before parent Deleted publication; split must fail, not succeed.
        ServiceUnitStateChannelImpl channel = new ServiceUnitStateChannelImpl(pulsar);
        ServiceUnitStateTableView tableView = mock(ServiceUnitStateTableView.class);
        when(tableView.get(childBundle.toString())).thenReturn(new ServiceUnitStateData(Owned, BROKER_ID, 1));
        channel.setTableView(tableView);
        channel.enable();

        NamespaceBundles existingBundles = mock(NamespaceBundles.class);
        NamespaceBundles splitBundles = mock(NamespaceBundles.class);
        when(bundleFactory.getBundlesAsync(ns)).thenReturn(CompletableFuture.completedFuture(existingBundles));
        when(namespaceService.getSplitBoundary(parentBundle, splitAlgorithm, List.of()))
                .thenReturn(CompletableFuture.completedFuture(Pair.of(splitBundles, List.of(childBundle))));
        when(namespaceService.updateNamespaceBundles(ns, splitBundles))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(namespaceService.updateNamespaceBundlesForPolicies(ns, splitBundles))
                .thenReturn(CompletableFuture.completedFuture(null));
        doAnswer(invocation -> {
            channel.close();
            return null;
        }).when(brokerService).refreshTopicToStatsMaps(parentBundle);

        CompletableFuture<Void> parentDeleteFailure = new CompletableFuture<>();
        channel.splitServiceUnitOnceAndRetry(namespaceService, bundleFactory, splitAlgorithm,
                parentBundle, List.of(childBundle), List.of(), parentData, new AtomicInteger(0),
                System.nanoTime(), parentDeleteFailure);
        assertFailedWith(parentDeleteFailure, ServiceUnitNotReadyException.class);
        verify(namespaceService, never()).onNamespaceBundleSplit(parentBundle);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCloseRetrySucceedsAfterInitialCloseFailure() throws Exception {
        // 1. ServiceUnitStateChannelImpl retains tableview on failed close() so retry closes it.
        ServiceUnitStateChannelImpl channel = newEnabledChannelWithoutBackingComponents();
        ServiceUnitStateTableView channelView = mock(ServiceUnitStateTableView.class);
        doThrow(new IOException("transient close error")).doNothing().when(channelView).close();
        channel.setTableView(channelView);

        assertThatThrownBy(channel::close).isInstanceOf(PulsarServerException.class);
        channel.close();
        verify(channelView, times(2)).close();

        // 2. ServiceUnitStateTableViewImpl retains view and producer on failed view.close() so retry closes both.
        ServiceUnitStateTableViewImpl topicTableView = new ServiceUnitStateTableViewImpl();
        TableView<ServiceUnitStateData> rawView = mock(TableView.class);
        Producer<ServiceUnitStateData> rawProducer = mock(Producer.class);
        doThrow(new IOException("transient view close error")).doNothing().when(rawView).close();
        topicTableView.setTestState(rawView, rawProducer);

        assertThatThrownBy(topicTableView::close).isInstanceOf(IOException.class);
        topicTableView.close();
        verify(rawView, times(2)).close();
        verify(rawProducer, times(1)).close();

        // 2b. ServiceUnitStateTableViewImpl skips already-closed view and retries only producer on producer failure.
        ServiceUnitStateTableViewImpl producerFailTableView = new ServiceUnitStateTableViewImpl();
        TableView<ServiceUnitStateData> closedView = mock(TableView.class);
        Producer<ServiceUnitStateData> failingProducer = mock(Producer.class);
        doThrow(new IOException("transient producer close error")).doNothing().when(failingProducer).close();
        producerFailTableView.setTestState(closedView, failingProducer);

        assertThatThrownBy(producerFailTableView::close).isInstanceOf(IOException.class);
        producerFailTableView.close();
        verify(closedView, times(1)).close();
        verify(failingProducer, times(2)).close();

        // 3. ServiceUnitStateMetadataStoreTableViewImpl retains view on failed close() so retry closes it.
        ServiceUnitStateMetadataStoreTableViewImpl metadataTableView =
                new ServiceUnitStateMetadataStoreTableViewImpl();
        MetadataStoreTableView<ServiceUnitStateData> rawMetadataView = mock(MetadataStoreTableView.class);
        doThrow(new RuntimeException("transient metadata view close error")).doNothing()
                .when(rawMetadataView).close();
        metadataTableView.setTableView(rawMetadataView);

        assertThatThrownBy(metadataTableView::close).isInstanceOf(RuntimeException.class);
        metadataTableView.close();
        verify(rawMetadataView, times(2)).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testTableViewFlushAndConcurrentCloseDoNotThrowNpe() throws Exception {
        // Deterministic flush() close race: close() runs between producer.flushAsync() and view.refreshAsync().
        // Real AbstractTableViewImpl.refreshAsync() returns a failed future after close(); verify that exception
        // propagates via ExecutionException instead of throwing NullPointerException on a cleared tableview field.
        ServiceUnitStateTableViewImpl topicTableView = new ServiceUnitStateTableViewImpl();
        TableView<ServiceUnitStateData> rawView = mock(TableView.class);
        Producer<ServiceUnitStateData> rawProducer = mock(Producer.class);
        AtomicBoolean rawViewClosed = new AtomicBoolean(false);
        doAnswer(invocation -> {
            rawViewClosed.set(true);
            return null;
        }).when(rawView).close();
        PulsarClientException.AlreadyClosedException viewAlreadyClosed =
                new PulsarClientException.AlreadyClosedException("TableView is already closed");
        when(rawView.refreshAsync()).thenAnswer(invocation -> rawViewClosed.get()
                ? CompletableFuture.failedFuture(viewAlreadyClosed)
                : CompletableFuture.completedFuture(null));
        when(rawProducer.flushAsync()).thenAnswer(invocation -> {
            topicTableView.close();
            return CompletableFuture.completedFuture(null);
        });
        topicTableView.setTestState(rawView, rawProducer);
        assertThatThrownBy(() -> topicTableView.flush(1_000))
                .isInstanceOf(ExecutionException.class)
                .hasCause(viewAlreadyClosed);
        verify(rawView).refreshAsync();

        // Concurrent close() against initialized ServiceUnitStateTableViewImpl and
        // ServiceUnitStateMetadataStoreTableViewImpl must never throw NPE.
        TableView<ServiceUnitStateData> liveView = mock(TableView.class);
        when(liveView.get(anyString())).thenReturn(new ServiceUnitStateData(Owned, BROKER_ID, 1));
        when(liveView.entrySet()).thenReturn(Set.of());
        Producer<ServiceUnitStateData> liveProducer = mock(Producer.class);
        TypedMessageBuilder<ServiceUnitStateData> msgBuilder = mock(TypedMessageBuilder.class);
        when(liveProducer.newMessage()).thenReturn(msgBuilder);
        when(msgBuilder.key(anyString())).thenReturn(msgBuilder);
        when(msgBuilder.value(any())).thenReturn(msgBuilder);
        when(msgBuilder.sendAsync()).thenReturn(CompletableFuture.completedFuture(null));

        MetadataStoreTableView<ServiceUnitStateData> liveMetadataView = mock(MetadataStoreTableView.class);
        when(liveMetadataView.get(anyString())).thenReturn(new ServiceUnitStateData(Owned, BROKER_ID, 1));
        when(liveMetadataView.entrySet()).thenReturn(Set.of());
        when(liveMetadataView.put(anyString(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(liveMetadataView.delete(anyString())).thenReturn(CompletableFuture.completedFuture(null));
        ServiceUnitStateMetadataStoreTableViewImpl metadataTableView =
                new ServiceUnitStateMetadataStoreTableViewImpl();

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicReference<Throwable> unexpectedError = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(2);
        ExecutorService executor = Executors.newFixedThreadPool(2, new DefaultThreadFactory("tableview-close-race"));
        ServiceUnitStateData sample = new ServiceUnitStateData(Owned, BROKER_ID, 1);
        try {
            Runnable worker = () -> {
                started.countDown();
                while (running.get() && unexpectedError.get() == null) {
                    try {
                        for (ServiceUnitStateTableView view : List.of(topicTableView, metadataTableView)) {
                            try {
                                view.get(BUNDLE);
                            } catch (IllegalStateException ignored) {
                            }
                            try {
                                view.entrySet();
                            } catch (IllegalStateException ignored) {
                            }
                            checkAsyncOutcome(view.put(BUNDLE, sample), unexpectedError);
                            checkAsyncOutcome(view.delete(BUNDLE), unexpectedError);
                        }
                    } catch (Throwable t) {
                        unexpectedError.compareAndSet(null, t);
                    }
                }
            };
            executor.submit(worker);
            executor.submit(worker);
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

            for (int i = 0; i < 200 && unexpectedError.get() == null; i++) {
                topicTableView.setTestState(liveView, liveProducer);
                metadataTableView.setTableView(liveMetadataView);
                topicTableView.close();
                metadataTableView.close();
            }
        } finally {
            running.set(false);
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            topicTableView.close();
            metadataTableView.close();
        }
        assertThat(unexpectedError.get())
                .as("concurrent close() on initialized table views must never throw NPE")
                .isNull();
    }

    @Test
    public void testConcurrentStartAndCloseNeverThrowsNullPointerException() throws Exception {
        PulsarService pulsar = mockPulsarService();

        BrokerRegistry brokerRegistry = mock(BrokerRegistry.class);
        when(brokerRegistry.isRegistered()).thenReturn(true);
        BrokerLookupData lookupData = mock(BrokerLookupData.class);
        when(brokerRegistry.lookupAsync(anyString()))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(lookupData)));

        LeaderElectionService leaderElectionService = mock(LeaderElectionService.class);
        when(leaderElectionService.readCurrentLeader())
                .thenReturn(CompletableFuture.completedFuture(
                        Optional.of(new LeaderBroker(BROKER_ID, "http://" + BROKER_ID))));

        ServiceUnitStateTableView tableView = mock(ServiceUnitStateTableView.class);
        doNothing().when(tableView).start(any(), any(), any(), any(), any());
        when(tableView.get(anyString())).thenReturn(new ServiceUnitStateData(Owned, BROKER_ID, 1));
        when(tableView.put(anyString(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(tableView.entrySet()).thenReturn(Set.of());
        when(tableView.ownedServiceUnits()).thenReturn(Set.of());

        ServiceUnitStateChannelImpl channel = new ServiceUnitStateChannelImpl(pulsar) {
            @Override
            protected BrokerRegistry getBrokerRegistry() {
                return brokerRegistry;
            }

            @Override
            protected LeaderElectionService getLeaderElectionService() {
                return leaderElectionService;
            }

            @Override
            ServiceUnitStateTableView createServiceUnitStateTableView() {
                return tableView;
            }
        };

        Unload unload = new Unload(BROKER_ID, BUNDLE, Optional.empty());
        Split split = new Split(BUNDLE, BROKER_ID, Map.of(
                "0x00000000_0x7fffffff", Optional.empty(),
                "0x7fffffff_0xffffffff", Optional.empty()));

        AtomicBoolean running = new AtomicBoolean(true);
        AtomicReference<Throwable> unexpectedError = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(2);
        ExecutorService executor = Executors.newFixedThreadPool(2, new DefaultThreadFactory("channel-close-race"));
        try {
            Runnable readerTask = () -> {
                started.countDown();
                while (running.get() && unexpectedError.get() == null) {
                    try {
                        checkAsyncOutcome(channel.getChannelOwnerAsync(), unexpectedError);
                        checkAsyncOutcome(channel.isChannelOwnerAsync(), unexpectedError);
                        checkAsyncOutcome(channel.getOwnerAsync(BUNDLE), unexpectedError);
                        channel.getAssigned(BUNDLE);
                        channel.isOwnedInLocalView(BUNDLE);
                        channel.getMetrics();
                        checkAsyncOutcome(channel.publishAssignEventAsync(BUNDLE, BROKER_ID), unexpectedError);
                        checkAsyncOutcome(channel.publishUnloadEventAsync(unload), unexpectedError);
                        checkAsyncOutcome(channel.publishSplitEventAsync(split), unexpectedError);
                        try {
                            channel.getOwnershipEntrySet();
                        } catch (IllegalStateException ignored) {
                        }
                        try {
                            channel.getOwnedServiceUnits();
                        } catch (IllegalStateException ignored) {
                        }
                    } catch (Throwable t) {
                        unexpectedError.compareAndSet(null, t);
                    }
                }
            };
            executor.submit(readerTask);
            executor.submit(readerTask);
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

            for (int i = 0; i < 100 && unexpectedError.get() == null; i++) {
                channel.start();
                channel.close();
            }
        } finally {
            running.set(false);
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            channel.close();
        }

        assertThat(unexpectedError.get())
                .as("concurrent start()/close() must never cause NPE or synchronous exception from async methods")
                .isNull();
    }

    private static void checkAsyncOutcome(CompletableFuture<?> future, AtomicReference<Throwable> unexpectedError) {
        if (!future.isDone()) {
            unexpectedError.compareAndSet(null,
                    new AssertionError("Expected future to complete immediately under synchronous mocks"));
            return;
        }
        future.whenComplete((__, ex) -> {
            if (ex != null) {
                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                if (!(cause instanceof IllegalStateException)) {
                    unexpectedError.compareAndSet(null, cause);
                }
            }
        });
    }
}
