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
package org.apache.pulsar.broker.service.scalable;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultChannelPromise;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.lookup.LookupResult;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.apache.pulsar.common.scalable.SegmentState;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Focused unit tests for {@link DagWatchSession}.
 *
 * <p>The deep namespace-lookup codepath inside {@code start()} (resolving per-segment
 * brokers and the controller broker) is covered by integration tests; these unit tests
 * stay in the parts that don't need a live {@code NamespaceService}: session lifecycle,
 * notification filtering, and the DAG proto built by {@link DagWatchSession#pushUpdate}.
 */
public class DagWatchSessionTest {

    private static final String TOPIC_PATH = "/admin/scalable-topics/tenant/ns/my-scalable";
    private static final TopicName TOPIC = TopicName.get("topic://tenant/ns/my-scalable");
    private static final long SESSION_ID = 42L;
    private static final String CONTROLLER_LOCK_PATH = TOPIC_PATH + "/controller";

    /** The retries the session scheduled, which run only when the test runs them. */
    private final Queue<Runnable> scheduledRetries = new ArrayDeque<>();
    private ScheduledFuture<?> lastScheduledFuture;
    private ScalableTopicResources resources;
    private ServerCnx cnx;
    private ChannelHandlerContext ctx;
    private BrokerService brokerService;
    private DagWatchSession session;

    @BeforeMethod
    public void setup() {
        resources = mock(ScalableTopicResources.class);
        cnx = mock(ServerCnx.class);
        ctx = mock(ChannelHandlerContext.class);
        brokerService = mock(BrokerService.class);

        when(resources.topicPath(TOPIC)).thenReturn(TOPIC_PATH);
        when(cnx.ctx()).thenReturn(ctx);
        when(ctx.writeAndFlush(any())).thenReturn(
                new DefaultChannelPromise(mock(Channel.class), ImmediateEventExecutor.INSTANCE).setSuccess());
        // Default: metadata store has a valid registerListener hook.
        var store = mock(org.apache.pulsar.metadata.api.MetadataStore.class);
        when(resources.getStore()).thenReturn(store);

        session = new DagWatchSession(SESSION_ID, TOPIC, cnx, resources, brokerService, true);
    }

    // --- identity / lifecycle ---

    @Test
    public void testSessionIdIsPreserved() {
        assertEquals(session.getSessionId(), SESSION_ID);
    }

    @Test
    public void testCloseIsIdempotent() {
        session.close();
        session.close(); // must not throw
    }

    // --- start() ---

    @Test
    public void testStartFailsWhenTopicMetadataMissingAndAutoCreateDisallowed() {
        // topic://... input + no scalable metadata + auto-create disallowed by policy or authorization =
        // TopicNotFound. (When auto-create is allowed the topic is created instead — covered
        // end-to-end by V5ScalableTopicAutoCreateTest.) Synthetic layouts are only produced
        // for persistent://... input (regular topics).
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(cnx.isAllowAutoTopicCreationAsync(TOPIC))
                .thenReturn(CompletableFuture.completedFuture(false));

        CompletableFuture<ScalableTopicLayoutResponse> future = session.start();

        assertTrue(future.isDone());
        assertTrue(future.isCompletedExceptionally());
        try {
            future.get();
            fail("expected failure");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail("interrupted");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            assertTrue(cause instanceof IllegalStateException, "got: " + cause);
            assertTrue(cause.getMessage().contains("not found"), cause.getMessage());
        }
    }

    @Test
    public void testStartDoesNotAutoCreateWhenCallerOptsOut() {
        // A namespace consumer opens its per-topic watch with createIfMissing=false. A topic://
        // lookup with no metadata must then fail not-found WITHOUT consulting auto-create policy or
        // creating the topic — so a deleted topic can't be resurrected by a reconnecting watch, even
        // when broker/namespace policy would otherwise allow auto-creation.
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));

        DagWatchSession s = new DagWatchSession(SESSION_ID, TOPIC, cnx, resources, brokerService, false);
        CompletableFuture<ScalableTopicLayoutResponse> future = s.start();

        assertTrue(future.isCompletedExceptionally());
        try {
            future.get();
            fail("expected failure");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail("interrupted");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof IllegalStateException, "got: " + e.getCause());
            assertTrue(e.getCause().getMessage().contains("not found"), e.getCause().getMessage());
        }
        // The opt-out short-circuits before policy is consulted and nothing is created.
        verify(cnx, never()).isAllowAutoTopicCreationAsync(any(TopicName.class));
        verify(brokerService, never()).getScalableTopicService();
    }

    // --- synthetic layout for not-yet-migrated regular topics ---

    @Test
    public void testStartBuildsSyntheticLayoutForNonPartitionedPersistentTopic() throws Exception {
        // persistent:// input + no scalable metadata + non-partitioned regular topic
        // (partitions=0) → synthetic layout with a single active legacy segment
        // covering [0x0000, 0xFFFF] that wraps the existing persistent:// topic.
        TopicName regular = TopicName.get("persistent://tenant/ns/my-regular");
        String regularPath = "/admin/scalable-topics/tenant/ns/my-regular";
        when(resources.topicPath(regular)).thenReturn(regularPath);
        when(resources.getScalableTopicMetadataAsync(regular, true))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(brokerService.fetchPartitionedTopicMetadataAsync(regular))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(0)));

        DagWatchSession s = new DagWatchSession(SESSION_ID, regular, cnx, resources, brokerService, true);
        ScalableTopicLayoutResponse response = s.start().get();

        assertEquals(response.epoch(), 0L);
        assertEquals(response.segments().size(), 1);
        SegmentInfo seg = response.segments().get(0L);
        assertNotNull(seg);
        assertEquals(seg.segmentId(), 0L);
        assertEquals(seg.hashRange().start(), 0x0000);
        assertEquals(seg.hashRange().end(), 0xFFFF);
        assertTrue(seg.isActive());
        assertTrue(seg.isLegacy(), "non-partitioned regular topic must wrap as a legacy segment");
        assertEquals(seg.legacyTopicName(), "persistent://tenant/ns/my-regular");
    }

    @Test
    public void testStartBuildsSyntheticLayoutForPartitionedPersistentTopic() throws Exception {
        // persistent:// input + no scalable metadata + 4-partition topic →
        // synthetic layout with 4 active legacy segments wrapping each
        // persistent://...-partition-K and equal-width contiguous hash ranges.
        TopicName regular = TopicName.get("persistent://tenant/ns/my-partitioned");
        String regularPath = "/admin/scalable-topics/tenant/ns/my-partitioned";
        when(resources.topicPath(regular)).thenReturn(regularPath);
        when(resources.getScalableTopicMetadataAsync(regular, true))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(brokerService.fetchPartitionedTopicMetadataAsync(regular))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(4)));

        DagWatchSession s = new DagWatchSession(SESSION_ID, regular, cnx, resources, brokerService, true);
        ScalableTopicLayoutResponse response = s.start().get();

        assertEquals(response.epoch(), 0L);
        assertEquals(response.segments().size(), 4);
        for (int k = 0; k < 4; k++) {
            SegmentInfo seg = response.segments().get((long) k);
            assertNotNull(seg, "missing segment for partition " + k);
            assertEquals(seg.segmentId(), k);
            assertTrue(seg.isActive());
            assertTrue(seg.isLegacy(), "partition " + k + " must wrap as a legacy segment");
            assertEquals(seg.legacyTopicName(),
                    "persistent://tenant/ns/my-partitioned-partition-" + k);
        }
        // Hash ranges cover [0x0000, 0xFFFF] contiguously and end at 0xFFFF inclusive
        // on the last segment.
        assertEquals(response.segments().get(0L).hashRange().start(), 0x0000);
        assertEquals(response.segments().get(3L).hashRange().end(), 0xFFFF);
        // No gaps between consecutive segments.
        for (int k = 0; k < 3; k++) {
            int endK = response.segments().get((long) k).hashRange().end();
            int startK1 = response.segments().get((long) (k + 1)).hashRange().start();
            assertEquals(startK1, endK + 1, "gap between partition " + k + " and " + (k + 1));
        }
    }

    @Test
    public void testStartRejectsIndividualPartitionInput() throws Exception {
        // A specific partition name must be rejected — the synthetic layout models the
        // whole partitioned topic, and wrapping a single partition would otherwise
        // produce nonsensical -partition-K-partition-J underlying names.
        TopicName partition = TopicName.get("persistent://tenant/ns/my-partitioned-partition-3");

        DagWatchSession s = new DagWatchSession(SESSION_ID, partition, cnx, resources, brokerService, true);
        CompletableFuture<ScalableTopicLayoutResponse> future = s.start();

        assertTrue(future.isCompletedExceptionally());
        try {
            future.get();
            fail("expected failure");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof IllegalArgumentException, "got: " + e.getCause());
            assertTrue(e.getCause().getMessage().contains("individual partition"),
                    e.getCause().getMessage());
        }
    }

    @Test
    public void testSyntheticLayoutPushedToClientCarriesResolvedTopicName() {
        // The synthetic-layout response goes through pushUpdate, which always emits the
        // canonical topic://... identity in resolved_topic_name regardless of input form.
        TopicName regular = TopicName.get("persistent://tenant/ns/my-regular");
        ScalableTopicLayoutResponse response = new ScalableTopicLayoutResponse(
                0L,
                Map.of(0L, SegmentInfo.activeLegacy(0L, HashRange.of(0x0000, 0xFFFF),
                        "persistent://tenant/ns/my-regular", 0L, 12345L)),
                null, null, null, null);

        DagWatchSession s = new DagWatchSession(SESSION_ID, regular, cnx, resources, brokerService, true);
        s.pushUpdate(response);

        ArgumentCaptor<ByteBuf> captor = ArgumentCaptor.forClass(ByteBuf.class);
        verify(ctx).writeAndFlush(captor.capture());
        BaseCommand cmd = parseFrame(captor.getValue());
        assertEquals(cmd.getScalableTopicUpdate().getResolvedTopicName(),
                "topic://tenant/ns/my-regular");
        // The legacy-segment marker round-trips through the wire format.
        var seg = cmd.getScalableTopicUpdate().getDag().getSegmentAt(0);
        assertTrue(seg.hasLegacyTopicName());
        assertEquals(seg.getLegacyTopicName(), "persistent://tenant/ns/my-regular");
    }

    @Test
    public void testStartRegistersWithResources() {
        // start() routes through the resources-level fan-out instead of registering
        // directly on the metadata store — that way close() can drop the
        // registration cleanly via deregisterPathListener.
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));

        session.start();

        verify(resources).registerPathListener(session);
    }

    @Test
    public void testCloseDeregistersPathListener() {
        // The whole point of the registry pattern: close() must remove the listener so
        // the per-event fan-out skips us. Otherwise we leak a stale entry per session
        // for the broker's lifetime.
        session.close();
        verify(resources).deregisterPathListener(session);
    }

    @Test
    public void testGetMetadataPathExposesTopicPath() {
        // The registry uses this for its dispatch filter — must exactly match the
        // path that the resources layer would generate for the topic.
        assertEquals(session.getMetadataPath(), TOPIC_PATH);
    }

    // --- onNotification filtering ---

    @Test
    public void testNotificationForUnrelatedPathIsIgnored() {
        session.onNotification(new Notification(NotificationType.Modified, "/some/other/path"));

        verify(resources, never()).getScalableTopicMetadataAsync(any(), anyBoolean());
    }

    @Test
    public void testDeletedNotificationIsIgnored() {
        session.onNotification(new Notification(NotificationType.Deleted, TOPIC_PATH));

        verify(resources, never()).getScalableTopicMetadataAsync(any(), anyBoolean());
    }

    @Test
    public void testNotificationAfterCloseIsIgnored() {
        session.close();
        session.onNotification(new Notification(NotificationType.Modified, TOPIC_PATH));

        verify(resources, never()).getScalableTopicMetadataAsync(any(), anyBoolean());
    }

    @Test
    public void testNotificationOnMatchingPathTriggersReload() {
        // Return an empty optional so we stop before the NamespaceService calls inside
        // buildResponse — we only care that the reload was kicked off.
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));

        session.onNotification(new Notification(NotificationType.Modified, TOPIC_PATH));

        verify(resources, times(1)).getScalableTopicMetadataAsync(TOPIC, true);
    }

    // --- reload after a change notification ---

    @Test
    public void testLayoutIsPushedOnceTheTopicRecordCanBeRead() {
        mockLookups();
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(readFailure(), readFailure(), readFailure(), recordAtEpoch(1L));

        notifyChange();
        runScheduledRetries();

        assertEquals(pushedEpochs(), List.of(1L));
    }

    @Test
    public void testLayoutIsPushedOnceTheSegmentOwnersCanBeLookedUp() {
        NamespaceService namespaceService = mockLookups();
        when(namespaceService.getBrokerServiceUrlAsync(any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("lookup failed")))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        // The record changes again before the retry, which must not push the layout read before it.
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(recordAtEpoch(1L), recordAtEpoch(2L));

        notifyChange();
        runScheduledRetries();

        assertEquals(pushedEpochs(), List.of(2L));
    }

    @Test
    public void testLayoutIsPushedOnceTheControllerLockCanBeRead() {
        mockLookups();
        when(resources.getStore().get(CONTROLLER_LOCK_PATH))
                .thenReturn(CompletableFuture.failedFuture(new MetadataStoreException("request timeout")))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(resources.getScalableTopicMetadataAsync(TOPIC, true)).thenReturn(recordAtEpoch(1L));

        notifyChange();
        runScheduledRetries();

        assertEquals(pushedEpochs(), List.of(1L));
    }

    @Test
    public void testLaterNotificationReplacesThePendingRetry() {
        mockLookups();
        when(resources.getScalableTopicMetadataAsync(TOPIC, true)).thenReturn(readFailure(), recordAtEpoch(2L));

        notifyChange();
        ScheduledFuture<?> retry = scheduledRetry();
        notifyChange();
        verify(retry).cancel(false);
        runScheduledRetries();

        assertEquals(pushedEpochs(), List.of(2L));
        // One read per notification, and no retry of the first one.
        verify(resources, times(2)).getScalableTopicMetadataAsync(TOPIC, true);
    }

    @Test
    public void testLaterNotificationReplacesTheRetryInFlight() {
        mockLookups();
        CompletableFuture<Optional<ScalableTopicMetadata>> retriedRead = new CompletableFuture<>();
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(readFailure(), retriedRead, recordAtEpoch(2L));

        notifyChange();
        assertEquals(scheduledRetries.size(), 1, "retries of the failed read");
        runScheduledRetries();
        notifyChange();
        retriedRead.complete(recordAtEpoch(1L).join());

        // The client applies whatever layout it gets last, so the older one must not follow the newer one.
        assertEquals(pushedEpochs(), List.of(2L));
    }

    @Test
    public void testLaterNotificationReplacesTheLookupsInFlight() {
        NamespaceService namespaceService = mockLookups();
        CompletableFuture<Optional<LookupResult>> ownerLookup = new CompletableFuture<>();
        when(namespaceService.getBrokerServiceUrlAsync(any(), any())).thenReturn(ownerLookup);
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(recordAtEpoch(1L), recordAtEpoch(2L));

        notifyChange();
        when(namespaceService.getBrokerServiceUrlAsync(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        notifyChange();
        ownerLookup.complete(Optional.empty());

        assertEquals(pushedEpochs(), List.of(2L));
    }

    @Test
    public void testCloseStopsThePendingRetry() {
        mockLookups();
        when(resources.getScalableTopicMetadataAsync(TOPIC, true)).thenReturn(readFailure(), recordAtEpoch(1L));

        notifyChange();
        ScheduledFuture<?> retry = scheduledRetry();
        session.close();
        verify(retry).cancel(false);
        runScheduledRetries();

        assertEquals(pushedEpochs(), List.of());
        verify(resources, times(1)).getScalableTopicMetadataAsync(TOPIC, true);
    }

    @Test
    public void testCloseDuringTheReadDropsTheReload() {
        NamespaceService namespaceService = mockLookups();
        CompletableFuture<Optional<ScalableTopicMetadata>> read = new CompletableFuture<>();
        when(resources.getScalableTopicMetadataAsync(TOPIC, true)).thenReturn(read);

        notifyChange();
        session.close();
        read.complete(recordAtEpoch(1L).join());

        assertEquals(pushedEpochs(), List.of());
        verify(namespaceService, never()).getBrokerServiceUrlAsync(any(), any());
    }

    // --- metadata store reconnection ---

    @Test
    public void testReconnectionRetriesTheReloadAndSupersedesAnEarlierRead() {
        mockLookups();
        CompletableFuture<Optional<ScalableTopicMetadata>> earlierRead = new CompletableFuture<>();
        when(resources.getScalableTopicMetadataAsync(TOPIC, true))
                .thenReturn(earlierRead, readFailure(), recordAtEpoch(2L));

        notifyChange();
        session.onReconnected();
        runScheduledRetries();
        earlierRead.complete(recordAtEpoch(1L).join());

        assertEquals(pushedEpochs(), List.of(2L));
    }

    @Test
    public void testLayoutChangedWhileDisconnectedIsPushedAfterReconnection() throws Exception {
        PulsarService pulsar = mock(PulsarService.class);
        NamespaceService namespaceService = mock(NamespaceService.class);
        when(brokerService.getPulsar()).thenReturn(pulsar);
        when(pulsar.getNamespaceService()).thenReturn(namespaceService);
        when(namespaceService.getBrokerServiceUrlAsync(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        DisconnectableMetadataStore store = new DisconnectableMetadataStore();
        ScalableTopicResources storeResources = new ScalableTopicResources(store, 30);
        // Registered after the listeners of the resources, which the store calls first: the session has handled
        // these events, or has missed them.
        Queue<Notification> notifications = new ConcurrentLinkedQueue<>();
        store.registerObserver(notifications::add);
        String path = storeResources.topicPath(TOPIC);
        try {
            storeResources.createScalableTopicAsync(TOPIC,
                    ScalableTopicController.createInitialMetadata(1, 1, Map.of())).get(10, TimeUnit.SECONDS);
            awaitNotification(notifications, new Notification(NotificationType.Created, path));
            session = new DagWatchSession(SESSION_ID, TOPIC, cnx, storeResources, brokerService, false);
            assertEquals(session.start().get(10, TimeUnit.SECONDS).epoch(), 0L);

            store.disconnect();
            storeResources.updateScalableTopicAsync(TOPIC, md -> md.toBuilder().epoch(1L).build())
                    .get(10, TimeUnit.SECONDS);
            awaitNotification(notifications, new Notification(NotificationType.Modified, path));
            store.reconnect(SessionEvent.Reconnected);

            ArgumentCaptor<ByteBuf> captor = ArgumentCaptor.forClass(ByteBuf.class);
            verify(ctx, timeout(10_000)).writeAndFlush(captor.capture());
            assertEquals(parseFrame(captor.getValue()).getScalableTopicUpdate().getDag().getEpoch(), 1L);
        } finally {
            session.close();
            storeResources.close();
            store.close();
        }
    }

    private static void awaitNotification(Queue<Notification> notifications, Notification notification) {
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> notifications.remove(notification));
    }

    @Test
    public void testReconnectionAfterCloseIsIgnored() {
        session.close();
        session.onReconnected();

        verify(resources, never()).getScalableTopicMetadataAsync(any(), anyBoolean());
    }

    // --- pushUpdate ---

    @Test
    public void testPushUpdateWritesDagToConnection() {
        ScalableTopicLayoutResponse response = buildSampleResponse(
                7L,
                Map.of(
                        0L, seg(0, 0x0000, 0x7FFF, SegmentState.SEALED, new long[]{}, new long[]{2L, 3L}, 0L, 5L),
                        2L, seg(2, 0x0000, 0x3FFF, SegmentState.ACTIVE, new long[]{0L}, new long[]{}, 7L, -1L),
                        3L, seg(3, 0x4000, 0x7FFF, SegmentState.ACTIVE, new long[]{0L}, new long[]{}, 7L, -1L)),
                Map.of(
                        2L, "pulsar://broker-a:6650",
                        3L, "pulsar://broker-b:6650"));

        session.pushUpdate(response);

        ArgumentCaptor<ByteBuf> captor = ArgumentCaptor.forClass(ByteBuf.class);
        verify(ctx).writeAndFlush(captor.capture());

        BaseCommand cmd = parseFrame(captor.getValue());
        assertEquals(cmd.getType(), BaseCommand.Type.SCALABLE_TOPIC_UPDATE);
        assertEquals(cmd.getScalableTopicUpdate().getSessionId(), SESSION_ID);

        var dag = cmd.getScalableTopicUpdate().getDag();
        assertEquals(dag.getEpoch(), 7L);
        assertEquals(dag.getSegmentsCount(), 3);

        // sealed parent should not have parentIds; its childIds should be 2, 3
        var parent = findSegment(dag, 0L);
        assertEquals(parent.getState(), org.apache.pulsar.common.api.proto.SegmentState.SEALED);
        assertEquals(parent.getChildIdsCount(), 2);
        assertEquals(parent.getChildIdAt(0), 2L);
        assertEquals(parent.getChildIdAt(1), 3L);
        assertEquals(parent.getCreatedAtEpoch(), 0L);
        assertEquals(parent.getSealedAtEpoch(), 5L);
        // wall-clock timestamps from seg() helper: createdAtMs = 1000 + id;
        // sealed segments add 100ms to that.
        assertEquals(parent.getCreatedAtMs(), 1_000L);
        assertTrue(parent.hasSealedAtMs(), "sealed segment must carry sealedAtMs");
        assertEquals(parent.getSealedAtMs(), 1_100L);

        // active children should reference parent 0
        var childA = findSegment(dag, 2L);
        assertEquals(childA.getState(), org.apache.pulsar.common.api.proto.SegmentState.ACTIVE);
        assertEquals(childA.getParentIdsCount(), 1);
        assertEquals(childA.getParentIdAt(0), 0L);
        assertEquals(childA.getCreatedAtEpoch(), 7L);
        // sealedAtEpoch is only written when non-negative
        assertTrue(!childA.hasSealedAtEpoch() || childA.getSealedAtEpoch() == 0,
                "active segment should not have sealedAtEpoch set");
        assertEquals(childA.getCreatedAtMs(), 1_002L);
        assertTrue(!childA.hasSealedAtMs() || childA.getSealedAtMs() == 0,
                "active segment should not have sealedAtMs set");

        // broker addresses only for the 2 active segments
        assertEquals(dag.getSegmentBrokersCount(), 2);
        Map<Long, String> brokerAddrs = new LinkedHashMap<>();
        for (int i = 0; i < dag.getSegmentBrokersCount(); i++) {
            brokerAddrs.put(dag.getSegmentBrokerAt(i).getSegmentId(),
                    dag.getSegmentBrokerAt(i).getBrokerUrl());
        }
        assertEquals(brokerAddrs.get(2L), "pulsar://broker-a:6650");
        assertEquals(brokerAddrs.get(3L), "pulsar://broker-b:6650");
    }

    @Test
    public void testPushUpdateAfterCloseIsNoop() {
        ScalableTopicLayoutResponse response = buildSampleResponse(
                0L,
                Map.of(0L, seg(0, 0x0000, 0xFFFF, SegmentState.ACTIVE, new long[]{}, new long[]{}, 0L, -1L)),
                Map.of());

        session.close();
        session.pushUpdate(response);

        verify(ctx, never()).writeAndFlush(any());
    }

    @Test
    public void testPushUpdateWithNullBrokerAddressMapOmitsBrokerSection() {
        // buildDagProto guards against a null address map (e.g., when upstream namespace
        // lookup short-circuits) and should not throw.
        ScalableTopicLayoutResponse response = new ScalableTopicLayoutResponse(
                1L,
                Map.of(0L, seg(0, 0x0000, 0xFFFF, SegmentState.ACTIVE, new long[]{}, new long[]{}, 0L, -1L)),
                null, null, null, null);

        session.pushUpdate(response);

        ArgumentCaptor<ByteBuf> captor = ArgumentCaptor.forClass(ByteBuf.class);
        verify(ctx).writeAndFlush(captor.capture());
        BaseCommand cmd = parseFrame(captor.getValue());
        assertEquals(cmd.getScalableTopicUpdate().getDag().getSegmentBrokersCount(), 0);
    }

    // ==== helpers ====

    /** Let the session build layouts, without an owner for any segment, and schedule retries. */
    private NamespaceService mockLookups() {
        PulsarService pulsar = mock(PulsarService.class);
        when(brokerService.getPulsar()).thenReturn(pulsar);
        scheduledRetries.clear();
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        when(pulsar.getExecutor()).thenReturn(executor);
        when(executor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            scheduledRetries.add(invocation.getArgument(0));
            lastScheduledFuture = mock(ScheduledFuture.class);
            return lastScheduledFuture;
        });
        NamespaceService namespaceService = mock(NamespaceService.class);
        when(pulsar.getNamespaceService()).thenReturn(namespaceService);
        when(namespaceService.getBrokerServiceUrlAsync(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(resources.controllerLockPath(TOPIC)).thenReturn(CONTROLLER_LOCK_PATH);
        when(resources.getStore().get(CONTROLLER_LOCK_PATH))
                .thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        return namespaceService;
    }

    private void notifyChange() {
        session.onNotification(new Notification(NotificationType.Modified, TOPIC_PATH));
    }

    /** The retry of the failed read, which must be the only one scheduled. */
    private ScheduledFuture<?> scheduledRetry() {
        assertEquals(scheduledRetries.size(), 1, "retries of the failed read");
        return lastScheduledFuture;
    }

    /**
     * Run the scheduled retries, and the ones they schedule, until none is left. That includes the
     * cancelled ones: cancelling doesn't stop a retry that has already started.
     */
    private void runScheduledRetries() {
        for (Runnable retry; (retry = scheduledRetries.poll()) != null; ) {
            retry.run();
        }
    }

    private static CompletableFuture<Optional<ScalableTopicMetadata>> readFailure() {
        return CompletableFuture.failedFuture(new MetadataStoreException("request timeout"));
    }

    private static CompletableFuture<Optional<ScalableTopicMetadata>> recordAtEpoch(long epoch) {
        return CompletableFuture.completedFuture(Optional.of(
                ScalableTopicController.createInitialMetadata(2, 4, Map.of()).toBuilder().epoch(epoch).build()));
    }

    /** Epochs of the layouts written to the client, in order. Releases the written frames. */
    private List<Long> pushedEpochs() {
        ArgumentCaptor<ByteBuf> frames = ArgumentCaptor.forClass(ByteBuf.class);
        verify(ctx, atLeast(0)).writeAndFlush(frames.capture());
        return frames.getAllValues().stream()
                .map(frame -> parseFrame(frame).getScalableTopicUpdate().getDag().getEpoch())
                .toList();
    }

    private static SegmentInfo seg(long id, int start, int end, SegmentState state,
                                   long[] parents, long[] children,
                                   long createdAt, long sealedAt) {
        // wall-clock timestamps don't matter for these wire-format tests; use a
        // deterministic non-zero value so the proto round-trip is observable.
        long createdAtMs = 1_000L + id;
        long sealedAtMs = state == SegmentState.SEALED ? createdAtMs + 100L : -1;
        return new SegmentInfo(
                id,
                HashRange.of(start, end),
                state,
                toList(parents),
                toList(children),
                createdAt,
                sealedAt,
                createdAtMs,
                sealedAtMs,
                null,
                List.of());
    }

    private static java.util.List<Long> toList(long[] arr) {
        java.util.List<Long> out = new java.util.ArrayList<>(arr.length);
        for (long v : arr) {
            out.add(v);
        }
        return out;
    }

    private static ScalableTopicLayoutResponse buildSampleResponse(
            long epoch,
            Map<Long, SegmentInfo> segments,
            Map<Long, String> brokerAddrs) {
        return new ScalableTopicLayoutResponse(epoch, segments, brokerAddrs, null, null, null);
    }

    private static org.apache.pulsar.common.api.proto.SegmentInfoProto findSegment(
            org.apache.pulsar.common.api.proto.ScalableTopicDAG dag, long id) {
        for (int i = 0; i < dag.getSegmentsCount(); i++) {
            if (dag.getSegmentAt(i).getSegmentId() == id) {
                return dag.getSegmentAt(i);
            }
        }
        fail("segment " + id + " not found");
        return null;
    }

    private static BaseCommand parseFrame(ByteBuf frame) {
        assertNotNull(frame);
        try {
            frame.skipBytes(4); // total size
            int cmdSize = (int) frame.readUnsignedInt();
            BaseCommand cmd = new BaseCommand();
            cmd.parseFrom(frame, cmdSize);
            // materialize() copies fields out of the backing buffer so it's safe to
            // release the frame before the caller reads fields back.
            cmd.materialize();
            return cmd;
        } finally {
            frame.release();
        }
    }
}
