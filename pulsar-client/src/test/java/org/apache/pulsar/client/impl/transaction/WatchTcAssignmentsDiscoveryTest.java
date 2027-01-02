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
package org.apache.pulsar.client.impl.transaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.collect.ForwardingConcurrentMap;
import com.google.common.collect.ForwardingIterator;
import com.google.common.collect.ForwardingSet;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultChannelPromise;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.LookupService;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TransactionMetaStoreHandler;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class WatchTcAssignmentsDiscoveryTest {

    @DataProvider
    public Object[][] watchRoutes() {
        // {watch connection is proxied, client uses TLS, client's listener name}
        return new Object[][] {
                {false, false, null}, {false, true, null}, {true, false, null}, {true, true, null},
                // The snapshot carries each leader's internal-listener URL, which such a client may not reach.
                {false, false, "external"}, {true, false, "external"}};
    }

    @Test(dataProvider = "watchRoutes")
    public void testAssignmentLeaderUsesTheDiscoveredDirectOrProxyRoute(boolean proxy, boolean tls,
                                                                        String listenerName) throws Exception {
        PulsarClientImpl client = spy((PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://service.invalid:6650").build());
        WatchTcAssignmentsDiscovery discovery = new WatchTcAssignmentsDiscovery(client);
        try {
            client.getConfiguration().setUseTls(tls);
            client.getConfiguration().setListenerName(listenerName);
            boolean viaServiceUrl = proxy || listenerName != null;
            InetSocketAddress service = InetSocketAddress.createUnresolved("service.invalid", tls ? 6651 : 6650);
            InetSocketAddress elected = InetSocketAddress.createUnresolved("elected.invalid", tls ? 6651 : 6650);
            LookupService lookup = mock(LookupService.class);
            when(lookup.isBinaryProtoLookupService()).thenReturn(true);
            when(lookup.resolveHost()).thenReturn(service);
            client.setLookup(lookup);
            ClientCnx control = mock(ClientCnx.class);
            when(control.isSupportsTcMetadataDiscovery()).thenReturn(true);
            when(control.isProxied()).thenReturn(proxy);
            Channel controlChannel = mock(Channel.class);
            ChannelHandlerContext context = mock(ChannelHandlerContext.class);
            when(control.ctx()).thenReturn(context);
            when(context.writeAndFlush(any())).thenAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                return new DefaultChannelPromise(controlChannel, ImmediateEventExecutor.INSTANCE).setSuccess();
            });
            AtomicReference<ClientCnx.TcAssignmentsWatcherSession> session = new AtomicReference<>();
            doAnswer(invocation -> {
                session.set(invocation.getArgument(1));
                return null;
            }).when(control).registerTcAssignmentsWatcher(anyLong(), any());
            doReturn(CompletableFuture.completedFuture(control)).when(client).getTcAssignmentsWatchConnection();
            // Before the route fix the watch always requested an any-broker pairing. Such a
            // ClientCnx is marked proxied even when the service endpoint is a direct broker.
            ClientCnx oldPaired = mock(ClientCnx.class);
            when(oldPaired.isSupportsTcMetadataDiscovery()).thenReturn(true);
            when(oldPaired.isProxied()).thenReturn(true);
            when(oldPaired.ctx()).thenReturn(context);
            doAnswer(invocation -> {
                session.set(invocation.getArgument(1));
                return null;
            }).when(oldPaired).registerTcAssignmentsWatcher(anyLong(), any());
            doReturn(CompletableFuture.completedFuture(oldPaired)).when(client).getAnyBrokerProxyConnection();
            // Routing is observable before coordinator handshake completion. Leave that future
            // pending so this subpackage fixture needs no access to ClientCnx's internal SPI.
            doReturn(new CompletableFuture<ClientCnx>()).when(client)
                    .getConnection(any(InetSocketAddress.class), any(InetSocketAddress.class), anyInt());

            CompletableFuture<Void> started = discovery.start();
            assertThat(session.get()).isNotNull();
            Map<Long, String[]> leaders = new LinkedHashMap<>();
            List<InetSocketAddress> unusable = new ArrayList<>();
            if (tls) {
                // A plaintext-only coordinator or one with a blank TLS URL must be skipped by a TLS client.
                leaders.put(1L, new String[] {"pulsar://plain-only.invalid:6650", null});
                unusable.add(InetSocketAddress.createUnresolved("plain-only.invalid", 6650));
                leaders.put(2L, new String[] {"pulsar://plain-only-blank.invalid:6650", "   "});
                unusable.add(InetSocketAddress.createUnresolved("plain-only-blank.invalid", 6650));
            } else {
                // A TLS-only coordinator must not prevent the client from discovering the next coordinator.
                leaders.put(1L, new String[] {null, "pulsar+ssl://tls-only.invalid:6651"});
                unusable.add(InetSocketAddress.createUnresolved("tls-only.invalid", 6651));
            }
            leaders.put(0L, new String[] {"pulsar://elected.invalid:6650", "pulsar+ssl://elected.invalid:6651"});
            session.get().onSnapshot(leaders.size(), leaders);
            assertThat(discovery.handlerForCoordinator(1L)).isNull();
            if (tls) {
                assertThat(discovery.handlerForCoordinator(2L)).isNull();
            }
            TransactionMetaStoreHandler electedHandler = discovery.handlerForCoordinator(0L);
            assertThat(electedHandler).isNotNull();
            assertThat(discovery.nextHandler()).isSameAs(electedHandler);
            assertThat(discovery.nextHandler()).isSameAs(electedHandler);
            started.get(5, TimeUnit.SECONDS);
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    verify(client).getConnection(eq(elected), eq(viaServiceUrl ? service : elected), anyInt()));
            if (viaServiceUrl) {
                verify(client).getProxyConnection(eq(elected), anyInt());
                for (InetSocketAddress address : unusable) {
                    verify(client, never()).getProxyConnection(eq(address), anyInt());
                }
            } else {
                verify(client, never()).getProxyConnection(any(), anyInt());
                for (InetSocketAddress address : unusable) {
                    verify(client, never()).getConnection(eq(address), any(), anyInt());
                }
                verify(lookup, never()).resolveHost();
                verify(client, never()).getAnyBrokerProxyConnection();
            }
        } finally {
            try {
                discovery.close();
            } finally {
                client.close();
            }
        }
    }

    /**
     * Reproduces apache/pulsar#28088: onSnapshot() checks {@code closed} once without any lock and
     * then creates and starts a handler per coordinator, while close() sets {@code closed}, closes
     * the handlers it can see and clears the map. A snapshot that passes the check while close()
     * completes inserts its handler after the map was cleared, so nobody closes it: it stays
     * active (armed request-timeout timer, reconnect loop) for the life of the client. The test
     * parks the snapshot thread right after the check — inside the configuration read that
     * selectLeaderUri() makes before handlers.compute() runs — lets close() complete, then lets
     * the snapshot finish. After close() has returned, no handler may be left for the coordinator.
     */
    @Test
    public void testCloseDuringInFlightSnapshotLeavesNoHandler() throws Exception {
        assertCloseDuringInFlightSnapshotLeavesNoHandler(Map.of(0L, new String[] {
                "pulsar://elected.invalid:6650", "pulsar+ssl://elected.invalid:6651"}));
    }

    /**
     * Same race, with a snapshot whose later coordinator has no usable leader URL. Rejecting that
     * entry must neither abort the snapshot before its re-check of {@code closed} nor leave the
     * handler that the snapshot inserted for the earlier coordinator behind.
     */
    @Test
    public void testCloseDuringInFlightSnapshotWithUnusableLeaderUriLeavesNoHandler() throws Exception {
        Map<Long, String[]> leaders = new LinkedHashMap<>();
        leaders.put(0L, new String[] {"pulsar://elected.invalid:6650", "pulsar+ssl://elected.invalid:6651"});
        leaders.put(1L, new String[] {"", null});
        assertCloseDuringInFlightSnapshotLeavesNoHandler(leaders);
    }

    private void assertCloseDuringInFlightSnapshotLeavesNoHandler(Map<Long, String[]> leaders)
            throws Exception {
        final String snapshotThreadName = "tc-assignments-snapshot-race";
        PulsarClientImpl client = spy((PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://service.invalid:6650").build());
        WatchTcAssignmentsDiscovery discovery = new WatchTcAssignmentsDiscovery(client);
        CountDownLatch snapshotPastClosedCheck = new CountDownLatch(1);
        CountDownLatch allowSnapshotToFinish = new CountDownLatch(1);
        AtomicBoolean parkSnapshotConfigurationCall = new AtomicBoolean(false);
        try {
            LookupService lookup = mock(LookupService.class);
            when(lookup.isBinaryProtoLookupService()).thenReturn(true);
            when(lookup.resolveHost()).thenReturn(
                    InetSocketAddress.createUnresolved("service.invalid", 6650));
            client.setLookup(lookup);
            ClientCnx control = mock(ClientCnx.class);
            when(control.isSupportsTcMetadataDiscovery()).thenReturn(true);
            when(control.isProxied()).thenReturn(false);
            ChannelHandlerContext context = mock(ChannelHandlerContext.class);
            Channel controlChannel = mock(Channel.class);
            when(control.ctx()).thenReturn(context);
            when(context.writeAndFlush(any())).thenAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                return new DefaultChannelPromise(controlChannel, ImmediateEventExecutor.INSTANCE)
                        .setSuccess();
            });
            AtomicReference<ClientCnx.TcAssignmentsWatcherSession> session = new AtomicReference<>();
            doAnswer(invocation -> {
                session.set(invocation.getArgument(1));
                return null;
            }).when(control).registerTcAssignmentsWatcher(anyLong(), any());
            doReturn(CompletableFuture.completedFuture(control)).when(client)
                    .getTcAssignmentsWatchConnection();
            // The handler's dial to the elected leader stays pending, so handler.start() is
            // observable and leaves no background connection work behind.
            doReturn(new CompletableFuture<ClientCnx>()).when(client)
                    .getConnection(any(InetSocketAddress.class), any(InetSocketAddress.class), anyInt());
            // selectLeaderUri() reads the client configuration after onSnapshot()'s closed check
            // and before handlers.compute() creates the handler; parking that read is the hook
            // between the check and the insertion, without touching production code. Only the
            // snapshot thread's call parks, so no other caller can consume the one-shot arm.
            doAnswer(invocation -> {
                if (parkSnapshotConfigurationCall.get()
                        && Thread.currentThread().getName().equals(snapshotThreadName)) {
                    parkSnapshotConfigurationCall.set(false);
                    snapshotPastClosedCheck.countDown();
                    allowSnapshotToFinish.await(30, TimeUnit.SECONDS);
                }
                return invocation.callRealMethod();
            }).when(client).getConfiguration();

            discovery.start();
            ClientCnx.TcAssignmentsWatcherSession watcher = session.get();
            assertThat(watcher).isNotNull();

            parkSnapshotConfigurationCall.set(true);
            AtomicReference<Throwable> snapshotFailure = new AtomicReference<>();
            Thread snapshot = new Thread(() -> {
                try {
                    watcher.onSnapshot(leaders.size(), leaders);
                } catch (Throwable t) {
                    snapshotFailure.set(t);
                }
            }, snapshotThreadName);
            snapshot.setDaemon(true);
            snapshot.start();
            // The snapshot passed onSnapshot()'s closed check (close() has not been called yet)
            // and is now between the check and handlers.compute().
            boolean parked = snapshotPastClosedCheck.await(10, TimeUnit.SECONDS);
            assertThat(parked)
                    .as("the in-flight snapshot must pass onSnapshot()'s closed check").isTrue();

            // close() runs while the snapshot is in flight. A fix that makes close() wait on the
            // in-flight snapshot simply does not return here; do not gate the resumption on it.
            CountDownLatch closeReturned = new CountDownLatch(1);
            Thread closer = new Thread(() -> {
                discovery.close();
                closeReturned.countDown();
            }, "tc-assignments-close-race");
            closer.setDaemon(true);
            closer.start();
            closeReturned.await(5, TimeUnit.SECONDS);

            // The snapshot resumes and finishes creating its handler and inserting it into the
            // map close() has just cleared.
            allowSnapshotToFinish.countDown();
            snapshot.join(TimeUnit.SECONDS.toMillis(10));
            closer.join(TimeUnit.SECONDS.toMillis(10));
            assertThat(snapshot.isAlive()).as("snapshot thread finished").isFalse();
            assertThat(closer.isAlive()).as("close() finished").isFalse();
            assertThat(snapshotFailure.get()).as("onSnapshot() must not throw").isNull();

            // close() has returned: the discovery must not hold a handler for the coordinator. A
            // handler created by the racing snapshot must have been closed or never created.
            TransactionMetaStoreHandler remaining = discovery.handlerForCoordinator(0L);
            assertThat(remaining)
                    .describedAs("close() racing an in-flight onSnapshot() must not leave a started "
                            + "TransactionMetaStoreHandler behind for coordinator 0")
                    .isNull();
        } finally {
            allowSnapshotToFinish.countDown();
            try {
                discovery.close();
            } finally {
                client.close();
            }
        }
    }

    /**
     * close() must not drop a handler it did not close. A snapshot that passed onSnapshot()'s
     * closed check inserts its handler after close() has swept the map and before close() is done
     * with it; the snapshot's own re-check of {@code closed} then runs after close() has returned.
     * The map parks the snapshot just before its insert and just after it, and parks close() when
     * its sweep of the map is over, so the handler is inserted between the two and the snapshot
     * re-checks last. The handler must end up closed.
     */
    @Test
    public void testHandlerInsertedWhileCloseSweepsIsClosed() throws Exception {
        final String snapshotThreadName = "tc-assignments-snapshot-sweep-race";
        final String closeThreadName = "tc-assignments-close-sweep-race";
        PulsarClientImpl client = spy((PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://service.invalid:6650").build());
        CountDownLatch snapshotBeforeInsert = new CountDownLatch(1);
        CountDownLatch releaseInsert = new CountDownLatch(1);
        CountDownLatch snapshotAfterInsert = new CountDownLatch(1);
        CountDownLatch releaseRecheck = new CountDownLatch(1);
        CountDownLatch closeSweepOver = new CountDownLatch(1);
        CountDownLatch releaseCloseSweep = new CountDownLatch(1);
        AtomicBoolean closeParked = new AtomicBoolean(false);
        AtomicReference<TransactionMetaStoreHandler> inserted = new AtomicReference<>();
        Runnable parkCloseAtEndOfSweep = () -> {
            if (Thread.currentThread().getName().equals(closeThreadName)
                    && closeParked.compareAndSet(false, true)) {
                closeSweepOver.countDown();
                await(releaseCloseSweep);
            }
        };
        ConcurrentMap<Long, TransactionMetaStoreHandler> map = new ForwardingConcurrentMap<>() {
            private final ConcurrentMap<Long, TransactionMetaStoreHandler> delegate =
                    new ConcurrentHashMap<>();

            @Override
            protected ConcurrentMap<Long, TransactionMetaStoreHandler> delegate() {
                return delegate;
            }

            @Override
            public TransactionMetaStoreHandler compute(Long key, BiFunction<? super Long,
                    ? super TransactionMetaStoreHandler, ? extends TransactionMetaStoreHandler> function) {
                boolean snapshot = Thread.currentThread().getName().equals(snapshotThreadName);
                if (snapshot) {
                    snapshotBeforeInsert.countDown();
                    await(releaseInsert);
                }
                TransactionMetaStoreHandler result = delegate.compute(key, function);
                if (snapshot) {
                    inserted.set(result);
                    snapshotAfterInsert.countDown();
                    await(releaseRecheck);
                }
                return result;
            }

            // close() sweeps either by iterating the keys or, in the earlier implementation, by
            // clearing the map; both mark the end of what it can see.
            @Override
            public Set<Long> keySet() {
                return new ForwardingSet<>() {
                    @Override
                    protected Set<Long> delegate() {
                        return delegate.keySet();
                    }

                    @Override
                    public Iterator<Long> iterator() {
                        return new ForwardingIterator<>() {
                            private final Iterator<Long> keys = delegate.keySet().iterator();

                            @Override
                            protected Iterator<Long> delegate() {
                                return keys;
                            }

                            @Override
                            public boolean hasNext() {
                                boolean hasNext = keys.hasNext();
                                if (!hasNext) {
                                    parkCloseAtEndOfSweep.run();
                                }
                                return hasNext;
                            }
                        };
                    }
                };
            }

            @Override
            public void clear() {
                parkCloseAtEndOfSweep.run();
                delegate.clear();
            }
        };
        WatchTcAssignmentsDiscovery discovery = new WatchTcAssignmentsDiscovery(client, map);
        try {
            LookupService lookup = mock(LookupService.class);
            when(lookup.isBinaryProtoLookupService()).thenReturn(true);
            when(lookup.resolveHost()).thenReturn(
                    InetSocketAddress.createUnresolved("service.invalid", 6650));
            client.setLookup(lookup);
            ClientCnx control = mock(ClientCnx.class);
            when(control.isSupportsTcMetadataDiscovery()).thenReturn(true);
            when(control.isProxied()).thenReturn(false);
            ChannelHandlerContext context = mock(ChannelHandlerContext.class);
            Channel controlChannel = mock(Channel.class);
            when(control.ctx()).thenReturn(context);
            when(context.writeAndFlush(any())).thenAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                return new DefaultChannelPromise(controlChannel, ImmediateEventExecutor.INSTANCE)
                        .setSuccess();
            });
            AtomicReference<ClientCnx.TcAssignmentsWatcherSession> session = new AtomicReference<>();
            doAnswer(invocation -> {
                session.set(invocation.getArgument(1));
                return null;
            }).when(control).registerTcAssignmentsWatcher(anyLong(), any());
            doReturn(CompletableFuture.completedFuture(control)).when(client)
                    .getTcAssignmentsWatchConnection();
            // The handler's dial to the elected leader stays pending, so no connection work is left behind.
            doReturn(new CompletableFuture<ClientCnx>()).when(client)
                    .getConnection(any(InetSocketAddress.class), any(InetSocketAddress.class), anyInt());

            discovery.start();
            ClientCnx.TcAssignmentsWatcherSession watcher = session.get();
            assertThat(watcher).isNotNull();

            Thread snapshot = new Thread(() -> watcher.onSnapshot(1, Map.of(0L, new String[] {
                    "pulsar://elected.invalid:6650", "pulsar+ssl://elected.invalid:6651"})),
                    snapshotThreadName);
            snapshot.setDaemon(true);
            snapshot.start();
            // The snapshot passed onSnapshot()'s closed check and is about to insert its handler.
            assertThat(snapshotBeforeInsert.await(10, TimeUnit.SECONDS)).isTrue();

            Thread closer = new Thread(discovery::close, closeThreadName);
            closer.setDaemon(true);
            closer.start();
            // close() swept the still empty map and has not returned yet.
            assertThat(closeSweepOver.await(10, TimeUnit.SECONDS)).isTrue();

            releaseInsert.countDown();
            assertThat(snapshotAfterInsert.await(10, TimeUnit.SECONDS)).isTrue();
            releaseCloseSweep.countDown();
            closer.join(TimeUnit.SECONDS.toMillis(10));
            assertThat(closer.isAlive()).as("close() finished").isFalse();

            releaseRecheck.countDown();
            snapshot.join(TimeUnit.SECONDS.toMillis(10));
            assertThat(snapshot.isAlive()).as("snapshot thread finished").isFalse();

            TransactionMetaStoreHandler handler = inserted.get();
            assertThat(handler).isNotNull();
            assertThat(String.valueOf(handler.getConnectHandleState()))
                    .describedAs("a handler inserted while close() was sweeping must be closed")
                    .isEqualTo("Closed");
            assertThat(discovery.handlerForCoordinator(0L)).isNull();
        } finally {
            releaseInsert.countDown();
            releaseRecheck.countDown();
            releaseCloseSweep.countDown();
            try {
                discovery.close();
            } finally {
                client.close();
            }
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    public void testUnsupportedBrokerFailsWithoutRetrying() {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.getConfiguration()).thenReturn(new ClientConfigurationData());
        // The connection helper fails rather than returning a connection without TC discovery.
        when(client.getTcAssignmentsWatchConnection()).thenReturn(CompletableFuture.failedFuture(
                new PulsarClientException.NotSupportedException(
                        "Broker does not support scalable-topics transactions")));
        WatchTcAssignmentsDiscovery discovery = new WatchTcAssignmentsDiscovery(client);
        try {
            CompletableFuture<Void> start = discovery.start();
            assertThat(start).isCompletedExceptionally();
            // Like the other initial-open failures, the future fails with the client exception itself.
            assertThat(start.handle((__, failure) -> failure).join())
                    .isInstanceOf(PulsarClientException.NotSupportedException.class)
                    .hasMessageContaining("Broker does not support scalable-topics transactions");
            verify(client, never()).timer();
        } finally {
            discovery.close();
        }
    }

    @Test
    public void testCloseDuringAttachRemovesTheRegisteredWatcher() throws Exception {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.getConfiguration()).thenReturn(new ClientConfigurationData());
        ClientCnx control = mock(ClientCnx.class);
        Channel controlChannel = mock(Channel.class);
        ChannelHandlerContext context = mock(ChannelHandlerContext.class);
        when(control.ctx()).thenReturn(context);
        when(context.writeAndFlush(any())).thenAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            return new DefaultChannelPromise(controlChannel, ImmediateEventExecutor.INSTANCE).setSuccess();
        });
        doReturn(CompletableFuture.completedFuture(control)).when(client).getTcAssignmentsWatchConnection();
        WatchTcAssignmentsDiscovery discovery = new WatchTcAssignmentsDiscovery(client);
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        Thread closer = new Thread(discovery::close, "close-watch-discovery");
        doAnswer(invocation -> {
            // attach() is in flight: it has passed its check of `closed` and published the connection but
            // has not registered the watcher yet. Close the discovery from another thread at this point and
            // let attach() go on once the closer is either blocked behind it or done.
            closer.start();
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(() ->
                    closer.getState() == Thread.State.BLOCKED || closer.getState() == Thread.State.TERMINATED);
            events.add("register");
            return null;
        }).when(control).registerTcAssignmentsWatcher(anyLong(), any());
        doAnswer(invocation -> events.add("remove")).when(control).removeTcAssignmentsWatcher(anyLong());

        discovery.start();
        closer.join(TimeUnit.SECONDS.toMillis(10));

        assertThat(closer.isAlive()).isFalse();
        // The watcher registered by the in-flight attach() must be removed by close(), not left behind.
        assertThat(events).containsExactly("register", "remove");
    }
}
