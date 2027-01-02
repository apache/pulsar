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
package org.apache.pulsar.client.impl;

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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.ReferenceCountUtil;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.protocol.TxnPropertyLimits;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

public class TransactionMetaStoreHandlerTest {

    @Test
    public void testMetadataDiscoveryRetriesTransientInitialConnectionPastLookupDeadline() throws Exception {
        @Cleanup
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650")
                .lookupTimeout(0, TimeUnit.MILLISECONDS)
                .operationTimeout(1, TimeUnit.SECONDS)
                .build();
        final CompletableFuture<Void> connectFuture = new CompletableFuture<>();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                15L, client, URI.create("pulsar://localhost:6650"), false, connectFuture);
        try {
            handler.setState(HandlerState.State.Connecting);
            awaitPastInitialLookupDeadline();
            assertThat(handler.connectionFailed(new PulsarClientException.TimeoutException("leader unavailable")))
                    .as("the assignment watch still owns this handler after its initial lookup deadline").isTrue();
            assertThat(connectFuture).isNotDone();
            assertThat(handler.getConnectHandleState()).isEqualTo(HandlerState.State.Connecting);

            CompletableFuture<TxnID> transaction = handler.newTransactionAsync(1, TimeUnit.MINUTES);
            Awaitility.await().untilAsserted(() -> assertThat(handler.getPendingRequestsCount()).isEqualTo(1));
            final List<ByteBuf> sentRequests = connectToSilentCoordinator(handler);
            final ByteBuf request = awaitFirstSentRequest(sentRequests);
            assertThat(connectFuture).isCompleted();
            assertThat(handler.getConnectHandleState()).isEqualTo(HandlerState.State.Ready);
            // A reconnectable handler does not remove the original operation's time limit.
            assertThat(transaction).failsWithin(Duration.ofSeconds(10))
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.TimeoutException.class);
            awaitReleased(handler, request);
        } finally {
            handler.close();
        }
    }

    @Test
    public void testLegacyDiscoveryKeepsInitialLookupDeadline() throws Exception {
        @Cleanup
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").lookupTimeout(0, TimeUnit.MILLISECONDS).build();
        final CompletableFuture<Void> connectFuture = new CompletableFuture<>();
        final TransactionMetaStoreHandler handler =
                new TransactionMetaStoreHandler(15L, client, "topic", connectFuture);
        try {
            handler.setState(HandlerState.State.Connecting);
            awaitPastInitialLookupDeadline();
            assertThat(handler.connectionFailed(new PulsarClientException.TimeoutException("leader unavailable")))
                    .isFalse();
            assertThat(connectFuture).isCompletedExceptionally();
            assertThat(handler.getConnectHandleState()).isEqualTo(HandlerState.State.Failed);
        } finally {
            handler.close();
        }
    }

    @Test
    public void testMetadataDiscoveryDoesNotRetryPermanentInitialConnectionFailure() throws Exception {
        @Cleanup
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        final CompletableFuture<Void> connectFuture = new CompletableFuture<>();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                15L, client, URI.create("pulsar://localhost:6650"), false, connectFuture);
        try {
            handler.setState(HandlerState.State.Connecting);
            assertThat(handler.connectionFailed(new PulsarClientException.AuthorizationException("denied"))).isFalse();
            assertThat(connectFuture).isCompletedExceptionally();
            assertThat(handler.getConnectHandleState()).isEqualTo(HandlerState.State.Failed);
        } finally {
            handler.close();
        }
    }

    @Test
    public void testRetargetedLeaderReconnectsOverTheNewRoute() throws Exception {
        @Cleanup
        final PulsarClientImpl client = spy((PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://service.invalid:6650").build());
        final InetSocketAddress service = InetSocketAddress.createUnresolved("service.invalid", 6650);
        final InetSocketAddress leader = InetSocketAddress.createUnresolved("leader.invalid", 6650);
        final LookupService lookup = mock(LookupService.class);
        when(lookup.isBinaryProtoLookupService()).thenReturn(true);
        when(lookup.resolveHost()).thenReturn(service);
        client.setLookup(lookup);
        final ClientCnx viaProxy = mock(ClientCnx.class);
        when(viaProxy.getRemoteEndpointProtocolVersion()).thenReturn(19);
        when(viaProxy.channel()).thenReturn(mock(Channel.class));
        answerConnectRequests(viaProxy);
        // The first dial through the proxy connects. Later dials stay pending, which leaves them observable.
        doReturn(CompletableFuture.completedFuture(viaProxy), new CompletableFuture<ClientCnx>())
                .when(client).getConnection(eq(leader), eq(service), anyInt());
        doReturn(new CompletableFuture<ClientCnx>()).when(client).getConnection(eq(leader), eq(leader), anyInt());
        final URI leaderUri = URI.create("pulsar://leader.invalid:6650");
        final TransactionMetaStoreHandler handler =
                new TransactionMetaStoreHandler(15L, client, leaderUri, true, new CompletableFuture<>());
        try {
            handler.start();
            Awaitility.await().untilAsserted(() ->
                    assertThat(handler.getConnectHandleState()).isEqualTo(HandlerState.State.Ready));

            // A snapshot from a direct watch connection keeps the leader and drops the proxy. Retargeting closes
            // the current connection, whose channel-inactive callback then reports the close to the handler.
            handler.retargetLeader(leaderUri, false);
            handler.connectionClosed(viaProxy);

            Awaitility.await().untilAsserted(() -> verify(client).getConnection(eq(leader), eq(leader), anyInt()));
            verify(client, times(1)).getProxyConnection(eq(leader), anyInt());
        } finally {
            handler.close();
        }
    }

    @Test
    public void testRetargetLeaderDoesNotCloseTheConnectionSharedWithOtherUsers() throws Exception {
        @Cleanup
        final PulsarClientImpl client = spy((PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://service.invalid:6650").build());
        final InetSocketAddress service = InetSocketAddress.createUnresolved("service.invalid", 6650);
        final InetSocketAddress leader = InetSocketAddress.createUnresolved("leader.invalid", 6650);
        final InetSocketAddress newLeader = InetSocketAddress.createUnresolved("new-leader.invalid", 6650);
        final LookupService lookup = mock(LookupService.class);
        when(lookup.isBinaryProtoLookupService()).thenReturn(true);
        when(lookup.resolveHost()).thenReturn(service);
        client.setLookup(lookup);
        final ConnectionPool pool = mock(ConnectionPool.class);
        doReturn(pool).when(client).getCnxPool();
        // The direct grab returns the pooled (leader, leader, key) connection: with the default
        // connectionsPerBroker=1 this is the same entry producers and consumers on that broker use.
        final ClientCnx shared = mock(ClientCnx.class);
        when(shared.getRemoteEndpointProtocolVersion()).thenReturn(19);
        final Channel sharedChannel = mock(Channel.class);
        when(shared.channel()).thenReturn(sharedChannel);
        answerConnectRequests(shared);
        doReturn(CompletableFuture.completedFuture(shared))
                .when(client).getConnection(eq(leader), eq(leader), anyInt());
        // The reconnect to the new leader stays pending, which leaves it observable without dialing.
        doReturn(new CompletableFuture<ClientCnx>())
                .when(client).getConnection(eq(newLeader), eq(newLeader), anyInt());
        final URI leaderUri = URI.create("pulsar://leader.invalid:6650");
        final URI newLeaderUri = URI.create("pulsar://new-leader.invalid:6650");
        final TransactionMetaStoreHandler handler =
                new TransactionMetaStoreHandler(15L, client, leaderUri, false, new CompletableFuture<>());
        try {
            handler.start();
            Awaitility.await().untilAsserted(() ->
                    assertThat(handler.getConnectHandleState()).isEqualTo(HandlerState.State.Ready));
            verify(shared).registerTransactionMetaStoreHandler(eq(15L), eq(handler));

            // A snapshot moves this coordinator's leadership to another broker while producers and
            // consumers keep using the old leader's connection.
            handler.retargetLeader(newLeaderUri, false);

            // The handler must drop only its own registration: closing the pooled connection would
            // disconnect every producer and consumer on it, as ClientCnx.channelInactive notifies them.
            verify(sharedChannel, never()).close();
            verify(shared).removeTransactionMetaStoreHandler(eq(15L), eq(handler));
            // connectionClosed releases it, which closes it only when pooling is disabled.
            verify(pool).releaseConnection(shared);
            // The handler still reconnects to the new leader.
            Awaitility.await().untilAsserted(() ->
                    verify(client).getConnection(eq(newLeader), eq(newLeader), anyInt()));
        } finally {
            handler.close();
        }
    }

    private static void awaitPastInitialLookupDeadline() {
        // The handler was built with a zero-millisecond lookup budget before this timestamp.
        long afterConstruction = System.currentTimeMillis();
        Awaitility.await().until(() -> System.currentTimeMillis() > afterConstruction);
    }

    @Test
    public void testStateChangeFailure() throws Exception {
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        final CompletableFuture<Void> connectFuture = new CompletableFuture<>();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                0L, client, "topic", connectFuture);
        final ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(19);
        answerConnectRequests(cnx);

        final Channel channel = mock(Channel.class);
        when(cnx.channel()).thenReturn(channel);

        // Set an invalid state so that the state change will fail
        handler.setState(HandlerState.State.Terminated);
        handler.connectionOpened(cnx);

        Awaitility.await().atMost(Duration.ofSeconds(3)).until(connectFuture::isDone);

        assertTrue(connectFuture.isCompletedExceptionally());
        assertEquals(handler.getState(), HandlerState.State.Terminated);
        verify(cnx, times(0)).registerTransactionMetaStoreHandler(anyLong(), any());

        client.close();
    }

    @Test
    public void testNotAllowedExceptionDoesNotCloseTheConnectionSharedWithOtherUsers() throws Exception {
        @Cleanup
        final PulsarClientImpl client = spy((PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build());
        final ConnectionPool pool = mock(ConnectionPool.class);
        doReturn(pool).when(client).getCnxPool();
        final CompletableFuture<Void> connectFuture = new CompletableFuture<>();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                15L, client, URI.create("pulsar://localhost:6650"), false, connectFuture);
        final ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(19);
        final Channel channel = mock(Channel.class);
        when(cnx.channel()).thenReturn(channel);
        // The broker refuses the coordinator client connect, e.g. the scalable TC is not enabled there.
        doAnswer(invocation -> {
            // Release the TC connect request, as the connection would once it is written.
            ReferenceCountUtil.release(invocation.getArgument(0));
            CompletableFuture<ProducerResponse> denied = new CompletableFuture<>();
            denied.completeExceptionally(new PulsarClientException.NotAllowedException(
                    "Scalable-topics transaction coordinator is not enabled on this broker"));
            return denied;
        }).when(cnx).sendRequestWithId(any(), anyLong());
        try {
            handler.connectionOpened(cnx);
            Awaitility.await().atMost(Duration.ofSeconds(3)).until(connectFuture::isDone);
            assertTrue(connectFuture.isCompletedExceptionally());
            // The connection came from the pool and is shared with producers and consumers on the
            // broker: a refused connect must not close it.
            verify(channel, never()).close();
            // A connection that is not pooled belongs to this handler alone and is released.
            verify(pool).releaseConnection(cnx);
            verify(cnx, times(0)).registerTransactionMetaStoreHandler(anyLong(), any());
        } finally {
            handler.close();
        }
    }

    @Test
    public void testRegisterToConnectionFailureDoesNotCloseTheSharedConnection() throws Exception {
        @Cleanup
        final PulsarClientImpl client = spy((PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build());
        final ConnectionPool pool = mock(ConnectionPool.class);
        doReturn(pool).when(client).getCnxPool();
        final CompletableFuture<Void> connectFuture = new CompletableFuture<>();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                0L, client, "topic", connectFuture);
        final ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(19);
        answerConnectRequests(cnx);
        final Channel channel = mock(Channel.class);
        when(cnx.channel()).thenReturn(channel);
        // The handler is terminated, so registering it on the connection fails after it opened.
        handler.setState(HandlerState.State.Terminated);
        try {
            handler.connectionOpened(cnx);
            Awaitility.await().atMost(Duration.ofSeconds(3)).until(connectFuture::isDone);
            assertTrue(connectFuture.isCompletedExceptionally());
            // The connection came from the pool and is shared with producers and consumers on the
            // broker: a failed registration must not close it.
            verify(channel, never()).close();
            // A connection that is not pooled belongs to this handler alone and is released.
            verify(pool).releaseConnection(cnx);
            verify(cnx, times(0)).registerTransactionMetaStoreHandler(anyLong(), any());
        } finally {
            handler.close();
        }
    }

    @Test
    public void testUnsupportedPropertiesFailBeforeWriteAndReleasePermit() throws Exception {
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        @Cleanup
        TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(0L, client, "topic",
                new CompletableFuture<>());
        int permits = handler.getAvailableRequestPermits();
        CompletableFuture<TxnID> queued = handler.newTransactionAsync(1, TimeUnit.MINUTES, Map.of("job", "one"));
        Awaitility.await().untilAsserted(() -> assertThat(handler.getPendingRequestsCount()).isOne());
        List<ByteBuf> sent = connectToSilentCoordinator(handler);
        assertUnsupportedProperties(queued);
        assertUnsupportedProperties(handler.newTransactionAsync(1, TimeUnit.MINUTES, Map.of("job", "two")));
        Awaitility.await().untilAsserted(() -> {
            assertThat(handler.getPendingRequestsCount()).isZero();
            assertThat(handler.getAvailableRequestPermits()).isEqualTo(permits);
        });
        assertThat(sent).isEmpty();
        handler.newTransactionAsync(1, TimeUnit.MINUTES, Map.of());
        awaitFirstSentRequest(sent);
    }

    @Test
    public void testPropertyLimitsFailBeforeWritingOrWaitingForAResponse() throws Exception {
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        @Cleanup
        TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(0L, client, "topic",
                new CompletableFuture<>());
        int permits = handler.getAvailableRequestPermits();
        Map<String, String> twoProperties = Map.of("a", "1", "b", "2");
        CompletableFuture<TxnID> queued = handler.newTransactionAsync(1, TimeUnit.MINUTES, twoProperties);
        List<byte[]> frames = new CopyOnWriteArrayList<>();
        List<ByteBuf> sent = connectToSilentCoordinator(handler, new TxnPropertyLimits(1, 256), frames);
        assertLimitFailure(queued, "maxTransactionProperties");
        assertLimitFailure(handler.newTransactionAsync(1, TimeUnit.MINUTES, twoProperties), "maxTransactionProperties");
        String key = "键".repeat(256);
        String value = "🚀".repeat(256);
        assertLimitFailure(handler.newTransactionAsync(1, TimeUnit.MINUTES, Map.of(key + "x", value)), "key");
        assertLimitFailure(handler.newTransactionAsync(1, TimeUnit.MINUTES, Map.of(key, value + "x")), "value");
        assertThat(sent).isEmpty();
        assertThat(handler.getAvailableRequestPermits()).isEqualTo(permits);
        assertThat(handler.getPendingRequestsCount()).isZero();

        CompletableFuture<TxnID> valid = handler.newTransactionAsync(1, TimeUnit.MINUTES, Map.of(key, value));
        ByteBuf first = awaitFirstSentRequest(sent);
        handler.setState(HandlerState.State.Connecting);
        connectToSilentCoordinator(handler, new TxnPropertyLimits(1, 255), frames);
        assertLimitFailure(valid, "maxTransactionPropertyLength");
        assertThat(frames).hasSize(1);
        awaitReleased(handler, first);
        assertThat(handler.getAvailableRequestPermits()).isEqualTo(permits);
    }

    private static void assertLimitFailure(CompletableFuture<TxnID> future, String reason) {
        assertThat(future).isCompletedExceptionally();
        assertThat(future).failsWithin(Duration.ofSeconds(1)).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(TransactionCoordinatorClientException.class).withMessageContaining(reason);
    }

    @Test
    public void testResendChecksNewLeaderSupport() throws Exception {
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        @Cleanup
        TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(0L, client,
                URI.create("pulsar://leader.invalid:6650"), false, new CompletableFuture<>());
        List<byte[]> frames = new CopyOnWriteArrayList<>();
        TxnPropertyLimits limits = new TxnPropertyLimits(1, 256);
        List<ByteBuf> sent = connectToSilentCoordinator(handler, limits, frames);
        CompletableFuture<TxnID> txn = handler.newTransactionAsync(1, TimeUnit.MINUTES, Map.of("job", "one"));
        ByteBuf first = awaitFirstSentRequest(sent);
        handler.setState(HandlerState.State.Connecting);
        connectToSilentCoordinator(handler, limits, frames);
        assertThat(frames).hasSize(2);
        assertThat(frames.get(0)).isNotEmpty();
        assertThat(frames.get(1)).isEqualTo(frames.get(0));
        handler.setState(HandlerState.State.Connecting);
        List<ByteBuf> resent = connectToSilentCoordinator(handler);
        assertUnsupportedProperties(txn);
        assertThat(resent).isEmpty();
        awaitReleased(handler, first);
    }

    @Test
    public void testQueuedPropertiesFailOnBrokerWithoutTcHandshake() throws Exception {
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        @Cleanup
        TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(0L, client, "topic",
                new CompletableFuture<>());
        CompletableFuture<TxnID> txn = handler.newTransactionAsync(1, TimeUnit.MINUTES, Map.of("job", "one"));
        ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(18);
        handler.connectionOpened(cnx).get(10, TimeUnit.SECONDS);
        assertUnsupportedProperties(txn);
        verify(cnx, never()).ctx();
        assertThat(handler.getPendingRequestsCount()).isZero();
    }

    private static void assertUnsupportedProperties(CompletableFuture<TxnID> txn) {
        assertThat(txn).failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(TransactionCoordinatorClientException.class)
                .withMessageContaining("does not support transaction properties");
    }

    @Test
    public void testFailedResendOnReconnectRemovesPendingRequest() throws Exception {
        @Cleanup
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        final CompletableFuture<Void> connectFuture = new CompletableFuture<>();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                0L, client, "topic", connectFuture);

        // Not connected yet: the request stays queued until the connection is opened.
        final CompletableFuture<TxnID> txnFuture = handler.newTransactionAsync(1, TimeUnit.MINUTES);
        Awaitility.await().untilAsserted(() -> assertEquals(handler.getPendingRequestsCount(), 1));

        final ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(19);
        answerConnectRequests(cnx);
        when(cnx.channel()).thenReturn(mock(Channel.class));
        // The handler is closed concurrently after it switched to Ready, but before it resends the pending
        // requests, so resending them fails.
        doAnswer(invocation -> {
            handler.close();
            return null;
        }).when(cnx).registerTransactionMetaStoreHandler(anyLong(), any());

        handler.connectionOpened(cnx).get(10, TimeUnit.SECONDS);

        assertThat(txnFuture).failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(TransactionCoordinatorClientException.MetaStoreHandlerNotReadyException.class);
        // The failed request has been completed and its op recycled, so it must not stay pending.
        assertEquals(handler.getPendingRequestsCount(), 0);
    }

    @Test
    public void testCloseFailsAndReleasesPendingRequests() throws Exception {
        @Cleanup
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                0L, client, "topic", new CompletableFuture<>());
        final List<ByteBuf> sentRequests = connectToSilentCoordinator(handler);
        final CompletableFuture<Void> commitFuture = handler.endTxnAsync(new TxnID(1, 1), TxnAction.COMMIT);
        final ByteBuf request = awaitFirstSentRequest(sentRequests);
        assertThat(request.refCnt()).as("reference held by the pending request").isEqualTo(1);
        assertThat(commitFuture).isNotDone();

        handler.close();

        assertThat(commitFuture).failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
        awaitReleased(handler, request);
    }

    @Test
    public void testCloseReleasesCancelledPendingRequests() throws Exception {
        @Cleanup
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").build();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                0L, client, "topic", new CompletableFuture<>());
        final List<ByteBuf> sentRequests = connectToSilentCoordinator(handler);
        final CompletableFuture<Void> commitFuture = handler.endTxnAsync(new TxnID(1, 1), TxnAction.COMMIT);
        final ByteBuf request = awaitFirstSentRequest(sentRequests);
        assertThat(request.refCnt()).as("reference held by the pending request").isEqualTo(1);
        // The caller gives up on the commit, whose request stays pending until its response, timeout or close.
        commitFuture.cancel(false);

        handler.close();

        awaitReleased(handler, request);
    }

    @Test
    public void testTimeoutReleasesCancelledPendingRequests() throws Exception {
        @Cleanup
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650")
                .operationTimeout(1, TimeUnit.SECONDS)
                .build();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                0L, client, "topic", new CompletableFuture<>());
        final List<ByteBuf> sentRequests = connectToSilentCoordinator(handler);
        final CompletableFuture<Void> commitFuture = handler.endTxnAsync(new TxnID(1, 1), TxnAction.COMMIT);
        // The caller gives up on the commit right away, long before its request times out.
        commitFuture.cancel(false);
        final ByteBuf request = awaitFirstSentRequest(sentRequests);

        awaitReleased(handler, request);
    }

    @Test
    public void testClientCloseFailsPendingRequestsQueuedBehindBusyExecutor() throws Exception {
        // A single internal executor, so the task below occupies the handler's.
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650")
                .ioThreads(1)
                .build();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                0L, client, "topic", new CompletableFuture<>());
        final List<ByteBuf> sentRequests = connectToSilentCoordinator(handler);
        final CompletableFuture<Void> commitFuture = handler.endTxnAsync(new TxnID(1, 1), TxnAction.COMMIT);
        final ByteBuf request = awaitFirstSentRequest(sentRequests);
        assertThat(request.refCnt()).as("reference held by the pending request").isEqualTo(1);
        // Occupy the executor until the client's shutdown interrupts it, so failing the pending request on close is
        // still queued when the shutdown stops the executor.
        occupyInternalExecutorUntilShutdown(client);

        handler.close();
        client.close();

        assertThat(commitFuture).failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
        awaitReleased(handler, request);
    }

    @Test
    public void testClientCloseFailsRequestsQueuedBeforeBeingSent() throws Exception {
        // A single internal executor, so the helper below occupies the handler's.
        final PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650")
                .ioThreads(1)
                .build();
        final TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                0L, client, "topic", new CompletableFuture<>());
        final List<ByteBuf> sentRequests = connectToSilentCoordinator(handler);
        final int availablePermits = handler.getAvailableRequestPermits();
        // Occupy the executor until the client's shutdown interrupts it, so the commit below is still queued, neither
        // pending nor sent, when the shutdown stops the executor.
        occupyInternalExecutorUntilShutdown(client);

        final CompletableFuture<Void> commitFuture = handler.endTxnAsync(new TxnID(1, 1), TxnAction.COMMIT);
        handler.close();
        client.close();

        assertThat(commitFuture).failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(TransactionCoordinatorClientException.MetaStoreHandlerNotReadyException.class);
        assertThat(sentRequests).as("sent requests").isEmpty();
        // The op released its permit, and its buffer with it.
        assertThat(handler.getAvailableRequestPermits()).isEqualTo(availablePermits);
        assertThat(handler.getPendingRequestsCount()).isZero();
    }

    // Occupies the client's internal executor until the client's shutdown interrupts it.
    private static void occupyInternalExecutorUntilShutdown(PulsarClientImpl client) throws InterruptedException {
        final CountDownLatch executorBusy = new CountDownLatch(1);
        client.getInternalExecutorService().execute(() -> {
            executorBusy.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(executorBusy.await(10, TimeUnit.SECONDS)).isTrue();
    }

    /**
     * Connects the handler to a mocked connection whose coordinator never answers, and returns the requests the
     * handler sends on it. The reference retained for each write is released, as the connection would once the
     * request is flushed.
     */
    private static List<ByteBuf> connectToSilentCoordinator(TransactionMetaStoreHandler handler) throws Exception {
        return connectToSilentCoordinator(handler, null, new CopyOnWriteArrayList<>());
    }

    private static List<ByteBuf> connectToSilentCoordinator(TransactionMetaStoreHandler handler,
                                                             TxnPropertyLimits limits,
                                                             List<byte[]> frames) throws Exception {
        final ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.getTxnPropertyLimits()).thenReturn(limits);
        when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(19);
        answerConnectRequests(cnx);
        when(cnx.channel()).thenReturn(mock(Channel.class));
        final List<ByteBuf> sentRequests = new CopyOnWriteArrayList<>();
        final ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(ctx.writeAndFlush(any(), any())).thenAnswer(invocation -> {
            final ByteBuf request = invocation.getArgument(0);
            // A channel consumes the bytes it writes. Retries still need to send the entire frame.
            byte[] frame = new byte[request.readableBytes()];
            request.readBytes(frame);
            frames.add(frame);
            request.release();
            sentRequests.add(request);
            return null;
        });
        when(cnx.ctx()).thenReturn(ctx);
        handler.connectionOpened(cnx).get(10, TimeUnit.SECONDS);
        return sentRequests;
    }

    private static void answerConnectRequests(ClientCnx cnx) {
        doAnswer(invocation -> {
            // Release the TC connect request, as the connection would once it is written.
            ReferenceCountUtil.release(invocation.getArgument(0));
            return CompletableFuture.completedFuture(null);
        }).when(cnx).sendRequestWithId(any(), anyLong());
    }

    private static ByteBuf awaitFirstSentRequest(List<ByteBuf> sentRequests) {
        Awaitility.await().untilAsserted(() -> assertThat(sentRequests).hasSize(1));
        return sentRequests.get(0);
    }

    private static void awaitReleased(TransactionMetaStoreHandler handler, ByteBuf request) {
        Awaitility.await().untilAsserted(() -> {
            assertThat(request.refCnt()).as("reference held by the pending request").isZero();
            assertThat(handler.getPendingRequestsCount()).isZero();
        });
    }
}
