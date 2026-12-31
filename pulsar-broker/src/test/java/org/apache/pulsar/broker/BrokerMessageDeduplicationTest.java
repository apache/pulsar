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
package org.apache.pulsar.broker;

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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.MessageDeduplication;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.policies.data.HierarchyTopicPolicies;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class BrokerMessageDeduplicationTest {

    private ManagedLedger managedLedger;
    private PersistentTopic topic;
    private MessageDeduplication deduplication;
    private ScheduledExecutorService executor;

    @BeforeMethod
    public void setUp() {
        final var pulsarService = mock(PulsarService.class);
        final var configuration = new ServiceConfiguration();
        configuration.setBrokerDeduplicationEntriesInterval(10);
        doReturn(configuration).when(pulsarService).getConfiguration();
        executor = Executors.newScheduledThreadPool(1, new ExecutorProvider.ExtendedThreadFactory("pulsar"));
        doReturn(executor).when(pulsarService).getExecutor();
        managedLedger = mock(ManagedLedger.class);
        topic = mock(PersistentTopic.class);
        doReturn(true).when(topic).isDeduplicationEnabled();
        deduplication = spy(new MessageDeduplication(pulsarService, topic, managedLedger));
        doReturn(true).when(deduplication).isEnabled();
    }

    @AfterMethod
    public void tearDown() {
        executor.shutdownNow();
    }

    @Test
    public void markerMessageNotDeduplicated() {
        Topic.PublishContext context = mock(Topic.PublishContext.class);
        doReturn(true).when(context).isMarkerMessage();

        MessageMetadata msgMetadata = new MessageMetadata();
        msgMetadata.setMarkerType(MarkerType.TXN_ABORT_VALUE);
        msgMetadata.setProducerName("p1");
        msgMetadata.setSequenceId(0);
        msgMetadata.setPublishTime(System.currentTimeMillis());
        byte[] metadataData = msgMetadata.toByteArray();
        ByteBuf byteBuf = UnpooledByteBufAllocator.DEFAULT.heapBuffer(metadataData.length + 4);
        byteBuf.writeInt(metadataData.length);
        byteBuf.writeBytes(metadataData);

        MessageDeduplication.MessageDupStatus status = deduplication.isDuplicate(context, byteBuf);
        assertEquals(status, MessageDeduplication.MessageDupStatus.NotDup);
    }

    @Test
    public void markerMessageNotRecordPersistent() {
        Topic.PublishContext context = mock(Topic.PublishContext.class);
        doReturn("p1").when(context).getProducerName();
         // marker message don't record message persisted.
        doReturn(true).when(context).isMarkerMessage();
        deduplication.recordMessagePersisted(context, null);
        verify(deduplication, never()).recordMessagePersistedNormal(any(), any());

        // a message that isn't a marker is recorded
        doReturn(false).when(context).isMarkerMessage();
        deduplication.recordMessagePersisted(context, null);
        verify(deduplication, times(1)).recordMessagePersistedNormal(any(), any());
    }

    @Test
    public void takeSnapshotSkipsWhenWritesArePending() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        doAnswer(invocation -> {
            ((AsyncCallbacks.OpenCursorCallback) invocation.getArgument(1)).openCursorComplete(cursor, null);
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doReturn(Map.of()).when(cursor).getProperties();
        doReturn(false).when(cursor).hasMoreEntries();

        final var policies = new HierarchyTopicPolicies();
        policies.getDeduplicationSnapshotIntervalSeconds().updateBrokerValue(1);
        doReturn(policies).when(topic).getHierarchyTopicPolicies();

        deduplication.checkStatus().get(3, TimeUnit.SECONDS);
        assertEquals(String.valueOf(deduplication.getStatus()), "Enabled");

        final var markDeletedPosition = mock(Position.class);
        final var lastConfirmedEntry = mock(Position.class);
        doReturn(1).when(lastConfirmedEntry).compareTo(any());
        doReturn(markDeletedPosition).when(cursor).getMarkDeletedPosition();
        doReturn(lastConfirmedEntry).when(managedLedger).getLastConfirmedEntry();

        // Sequence id 0 is persisted at 1:0 and recorded.
        Topic.PublishContext context0 = mock(Topic.PublishContext.class);
        doReturn("p1").when(context0).getProducerName();
        doReturn(0L).when(context0).getSequenceId();
        doReturn(0L).when(context0).getHighestSequenceId();
        deduplication.recordMessagePersisted(context0, mock(Position.class));

        // Sequence id 1 is persisted at 1:1 (the last confirmed entry already covers it) but
        // recordMessagePersisted has not run for it yet: a non-marker write is still in flight. A snapshot
        // taken now would store {p1=0} at 1:1, and a resend of sequence id 1 would not be
        // recognised as a duplicate after recovery.
        doReturn(new AtomicLong(1)).when(topic).getPendingNonMarkerWriteOps();
        deduplication.takeSnapshot();
        verify(cursor, never()).asyncMarkDelete(any(), any(), any(), any());

        // Once the write completes and sequence id 1 is recorded, the snapshot is taken at 1:1.
        Topic.PublishContext context1 = mock(Topic.PublishContext.class);
        doReturn("p1").when(context1).getProducerName();
        doReturn(1L).when(context1).getSequenceId();
        doReturn(1L).when(context1).getHighestSequenceId();
        deduplication.recordMessagePersisted(context1, mock(Position.class));
        doReturn(new AtomicLong(0)).when(topic).getPendingNonMarkerWriteOps();
        deduplication.takeSnapshot();

        final var propertiesCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cursor, times(1)).asyncMarkDelete(eq(lastConfirmedEntry), propertiesCaptor.capture(), any(), any());
        assertEquals(propertiesCaptor.getValue(), Map.of("p1", 1L));
    }

    @Test
    public void takeSnapshotProceedsWhenOnlyMarkerWritesArePending() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        doAnswer(invocation -> {
            ((AsyncCallbacks.OpenCursorCallback) invocation.getArgument(1)).openCursorComplete(cursor, null);
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doReturn(Map.of()).when(cursor).getProperties();
        doReturn(false).when(cursor).hasMoreEntries();

        final var policies = new HierarchyTopicPolicies();
        policies.getDeduplicationSnapshotIntervalSeconds().updateBrokerValue(1);
        doReturn(policies).when(topic).getHierarchyTopicPolicies();

        deduplication.checkStatus().get(3, TimeUnit.SECONDS);
        assertEquals(String.valueOf(deduplication.getStatus()), "Enabled");

        final var markDeletedPosition = mock(Position.class);
        final var lastConfirmedEntry = mock(Position.class);
        doReturn(1).when(lastConfirmedEntry).compareTo(any());
        doReturn(markDeletedPosition).when(cursor).getMarkDeletedPosition();
        doReturn(lastConfirmedEntry).when(managedLedger).getLastConfirmedEntry();

        // Sequence id 0 is persisted at 1:0 and recorded.
        Topic.PublishContext context0 = mock(Topic.PublishContext.class);
        doReturn("p1").when(context0).getProducerName();
        doReturn(0L).when(context0).getSequenceId();
        doReturn(0L).when(context0).getHighestSequenceId();
        deduplication.recordMessagePersisted(context0, mock(Position.class));

        // Only a replicated-subscription marker write is in flight: it never records a sequence id,
        // so it cannot create the missed-sequence-id window, and the snapshot must not wait for it.
        // (The old all-writes guard would have skipped the snapshot here.)
        doReturn(new AtomicLong(1)).when(topic).getPendingWriteOps();
        doReturn(new AtomicLong(0)).when(topic).getPendingNonMarkerWriteOps();
        deduplication.takeSnapshot();

        final var propertiesCaptor = ArgumentCaptor.forClass(Map.class);
        verify(cursor, times(1)).asyncMarkDelete(eq(lastConfirmedEntry), propertiesCaptor.capture(), any(), any());
        assertEquals(propertiesCaptor.getValue(), Map.of("p1", 0L));
    }

    @Test
    public void takeSnapshotForCursorAdvanceSkipsPendingWritesAndWaitsForPendingSnapshot() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        doAnswer(invocation -> {
            ((AsyncCallbacks.OpenCursorCallback) invocation.getArgument(1)).openCursorComplete(cursor, null);
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doReturn(Map.of()).when(cursor).getProperties();
        doReturn(false).when(cursor).hasMoreEntries();

        final var policies = new HierarchyTopicPolicies();
        policies.getDeduplicationSnapshotIntervalSeconds().updateBrokerValue(1);
        doReturn(policies).when(topic).getHierarchyTopicPolicies();
        final var pendingNonMarkerWrites = new AtomicLong();
        doReturn(pendingNonMarkerWrites).when(topic).getPendingNonMarkerWriteOps();

        deduplication.checkStatus().get(3, TimeUnit.SECONDS);
        assertEquals(String.valueOf(deduplication.getStatus()), "Enabled");

        final Position markDeletedPosition = PositionFactory.create(1, 0);
        final Position firstPosition = PositionFactory.create(1, 1);
        final Position secondPosition = PositionFactory.create(1, 2);
        doReturn(markDeletedPosition).when(cursor).getMarkDeletedPosition();
        doReturn(firstPosition).when(managedLedger).getLastConfirmedEntry();

        final List<Position> markDeletePositions = new ArrayList<>();
        final List<Map<String, Long>> markDeleteProperties = new ArrayList<>();
        final List<AsyncCallbacks.MarkDeleteCallback> markDeleteCallbacks = new ArrayList<>();
        doAnswer(invocation -> {
            markDeletePositions.add(invocation.getArgument(0));
            markDeleteProperties.add(invocation.getArgument(1));
            markDeleteCallbacks.add(invocation.getArgument(2));
            return null;
        }).when(cursor).asyncMarkDelete(any(), any(), any(), any());

        Topic.PublishContext context0 = mock(Topic.PublishContext.class);
        doReturn("p1").when(context0).getProducerName();
        doReturn(0L).when(context0).getSequenceId();
        doReturn(0L).when(context0).getHighestSequenceId();
        deduplication.recordMessagePersisted(context0, firstPosition);

        // Start a snapshot that has not completed yet.
        deduplication.takeSnapshot();
        assertEquals(markDeletePositions, List.of(firstPosition));
        assertEquals(markDeleteProperties, List.of(Map.of("p1", 0L)));

        Topic.PublishContext context1 = mock(Topic.PublishContext.class);
        doReturn("p1").when(context1).getProducerName();
        doReturn(1L).when(context1).getSequenceId();
        doReturn(1L).when(context1).getHighestSequenceId();
        deduplication.recordMessagePersisted(context1, secondPosition);
        doReturn(secondPosition).when(managedLedger).getLastConfirmedEntry();

        // A write still in flight can have an entry behind the last confirmed entry without its sequence id recorded.
        pendingNonMarkerWrites.set(1);
        assertFalse(deduplication.takeSnapshotForCursorAdvance().get(3, TimeUnit.SECONDS));
        assertEquals(markDeletePositions, List.of(firstPosition));

        pendingNonMarkerWrites.set(0);
        final var advanceFuture = deduplication.takeSnapshotForCursorAdvance();
        assertFalse(advanceFuture.isDone());
        // The first snapshot must finish first, and its position is stale, so another snapshot is needed.
        markDeleteCallbacks.get(0).markDeleteComplete(null);
        assertEquals(markDeletePositions, List.of(firstPosition, secondPosition));
        assertFalse(advanceFuture.isDone());
        markDeleteCallbacks.get(1).markDeleteComplete(null);
        assertTrue(advanceFuture.get(3, TimeUnit.SECONDS));
        assertEquals(markDeleteProperties, List.of(Map.of("p1", 0L), Map.of("p1", 1L)));
    }

    @Test
    public void checkStatusFail() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        doAnswer(invocation -> {
            ((AsyncCallbacks.OpenCursorCallback) invocation.getArgument(1)).openCursorComplete(cursor, null);
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doReturn(true).when(cursor).hasMoreEntries();
        doReturn(Map.of()).when(cursor).getProperties();
        try {
            doAnswer(invocation -> {
                throw new RuntimeException("asyncReadEntries failed");
            }).when(cursor).asyncReadEntries(anyInt(), anyLong(), any(), any(), any());
            deduplication.checkStatus().get(3, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof RuntimeException);
            assertTrue(e.getMessage().contains("asyncReadEntries failed"));
        }
        assertEquals(String.valueOf(deduplication.getStatus()), "Failed");
    }

    @Test
    public void checkStatusDoesNotStartMultipleRecoveries() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        final var openCursorCallback = new AtomicReference<AsyncCallbacks.OpenCursorCallback>();
        doAnswer(invocation -> {
            openCursorCallback.set(invocation.getArgument(1));
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doReturn(Map.of()).when(cursor).getProperties();
        doReturn(false).when(cursor).hasMoreEntries();

        final var firstCheckStatus = deduplication.checkStatus();
        assertFalse(firstCheckStatus.isDone());
        assertEquals(String.valueOf(deduplication.getStatus()), "Recovering");

        final var secondCheckStatus = deduplication.checkStatus();
        assertFalse(secondCheckStatus.isDone());
        verify(managedLedger, times(1)).asyncOpenCursor(any(), any(), any());

        openCursorCallback.get().openCursorComplete(cursor, null);
        firstCheckStatus.get(3, TimeUnit.SECONDS);
        secondCheckStatus.get(3, TimeUnit.SECONDS);
        assertEquals(String.valueOf(deduplication.getStatus()), "Enabled");
        verify(managedLedger, times(1)).asyncOpenCursor(any(), any(), any());
    }

    @Test
    public void checkStatusDisablesAfterRecoveryCompletesWhenPolicyChanges() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        final var shouldEnableDeduplication = new AtomicReference<>(true);
        final var openCursorCallback = new AtomicReference<AsyncCallbacks.OpenCursorCallback>();
        doAnswer(invocation -> shouldEnableDeduplication.get()).when(topic).isDeduplicationEnabled();
        doAnswer(invocation -> {
            openCursorCallback.set(invocation.getArgument(1));
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doAnswer(invocation -> {
            ((AsyncCallbacks.DeleteCursorCallback) invocation.getArgument(1)).deleteCursorComplete(null);
            return null;
        }).when(managedLedger).asyncDeleteCursor(any(), any(), any());
        doReturn(Map.of("from-snapshot", 10L)).when(cursor).getProperties();
        doReturn(false).when(cursor).hasMoreEntries();

        final var enableFuture = deduplication.checkStatus();
        assertFalse(enableFuture.isDone());
        assertEquals(String.valueOf(deduplication.getStatus()), "Recovering");

        shouldEnableDeduplication.set(false);
        final var disableFuture = deduplication.checkStatus();
        assertFalse(disableFuture.isDone());
        verify(managedLedger, times(1)).asyncOpenCursor(any(), any(), any());

        openCursorCallback.get().openCursorComplete(cursor, null);
        enableFuture.get(3, TimeUnit.SECONDS);
        disableFuture.get(3, TimeUnit.SECONDS);

        assertEquals(String.valueOf(deduplication.getStatus()), "Disabled");
        assertEquals(deduplication.getLastPublishedSequenceId("from-snapshot"), -1L);
        verify(managedLedger, times(1)).asyncDeleteCursor(any(), any(), any());
    }

    @Test
    public void checkStatusDisablesAfterRecoveryFailsWhenPolicyChanges() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        final var shouldEnableDeduplication = new AtomicReference<>(true);
        final var openCursorCallback = new AtomicReference<AsyncCallbacks.OpenCursorCallback>();
        doAnswer(invocation -> shouldEnableDeduplication.get()).when(topic).isDeduplicationEnabled();
        doAnswer(invocation -> {
            openCursorCallback.set(invocation.getArgument(1));
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doAnswer(invocation -> {
            ((AsyncCallbacks.DeleteCursorCallback) invocation.getArgument(1)).deleteCursorComplete(null);
            return null;
        }).when(managedLedger).asyncDeleteCursor(any(), any(), any());
        doReturn(Map.of()).when(cursor).getProperties();
        doReturn(true).when(cursor).hasMoreEntries();
        doAnswer(invocation -> {
            throw new RuntimeException("asyncReadEntries failed");
        }).when(cursor).asyncReadEntries(anyInt(), anyLong(), any(), any(), any());

        final var enableFuture = deduplication.checkStatus();
        assertFalse(enableFuture.isDone());
        assertEquals(String.valueOf(deduplication.getStatus()), "Recovering");

        shouldEnableDeduplication.set(false);
        final var disableFuture = deduplication.checkStatus();
        assertFalse(disableFuture.isDone());

        openCursorCallback.get().openCursorComplete(cursor, null);
        try {
            enableFuture.get(3, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof RuntimeException);
            assertTrue(e.getMessage().contains("asyncReadEntries failed"));
        }
        disableFuture.get(3, TimeUnit.SECONDS);

        assertEquals(String.valueOf(deduplication.getStatus()), "Disabled");
        verify(managedLedger, times(1)).asyncDeleteCursor(any(), any(), any());
    }

    @Test
    public void checkStatusRetriesCursorDeleteAfterFailureOnInitialDisable() throws Exception {
        final var deleteCursorCallback = new AtomicReference<AsyncCallbacks.DeleteCursorCallback>();
        doReturn(false).when(topic).isDeduplicationEnabled();
        doAnswer(invocation -> {
            deleteCursorCallback.set(invocation.getArgument(1));
            return null;
        }).when(managedLedger).asyncDeleteCursor(any(), any(), any());

        deduplication.checkStatus().get(3, TimeUnit.SECONDS);
        assertEquals(String.valueOf(deduplication.getStatus()), "Removing");
        deleteCursorCallback.get().deleteCursorFailed(new ManagedLedgerException("delete failed"), null);
        assertEquals(String.valueOf(deduplication.getStatus()), "Failed");

        final var retryFuture = deduplication.checkStatus();
        verify(managedLedger, times(2)).asyncDeleteCursor(any(), any(), any());
        deleteCursorCallback.get().deleteCursorComplete(null);
        retryFuture.get(3, TimeUnit.SECONDS);

        assertEquals(String.valueOf(deduplication.getStatus()), "Disabled");
    }

    @Test
    public void checkStatusRetriesAfterFailedEnable() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        doAnswer(invocation -> {
            ((AsyncCallbacks.OpenCursorCallback) invocation.getArgument(1)).openCursorComplete(cursor, null);
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doReturn(Map.of("from-snapshot", 10L)).when(cursor).getProperties();

        final var hasMoreEntriesCalls = new AtomicInteger();
        doAnswer(invocation -> hasMoreEntriesCalls.getAndIncrement() == 0).when(cursor).hasMoreEntries();
        doAnswer(invocation -> {
            throw new RuntimeException("asyncReadEntries failed");
        }).when(cursor).asyncReadEntries(anyInt(), anyLong(), any(), any(), any());

        try {
            deduplication.checkStatus().get(3, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof RuntimeException);
            assertTrue(e.getMessage().contains("asyncReadEntries failed"));
        }
        assertEquals(String.valueOf(deduplication.getStatus()), "Failed");

        final var retry = deduplication.checkStatus();
        retry.get(3, TimeUnit.SECONDS);
        assertEquals(String.valueOf(deduplication.getStatus()), "Enabled");
        assertEquals(deduplication.getLastPublishedSequenceId("from-snapshot"), 10L);
        verify(cursor, times(2)).rewind();
        verify(managedLedger, times(2)).asyncOpenCursor(any(), any(), any());
    }

    @Test
    public void checkStatusRetriesFailedEnableAutomatically() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        final var openAttempts = new AtomicInteger();
        doAnswer(invocation -> {
            final var callback = (AsyncCallbacks.OpenCursorCallback) invocation.getArgument(1);
            if (openAttempts.getAndIncrement() == 0) {
                callback.openCursorFailed(new ManagedLedgerException("open failed"), null);
            } else {
                callback.openCursorComplete(cursor, null);
            }
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doReturn(Map.of()).when(cursor).getProperties();
        doReturn(false).when(cursor).hasMoreEntries();

        try {
            deduplication.checkStatus().get(3, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof ManagedLedgerException);
            assertTrue(e.getMessage().contains("open failed"));
        }
        assertEquals(String.valueOf(deduplication.getStatus()), "Failed");

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertEquals(String.valueOf(deduplication.getStatus()), "Enabled"));
        verify(managedLedger, times(2)).asyncOpenCursor(any(), any(), any());
    }

    @Test
    public void checkStatusRetriesFailedDisableAutomatically() throws Exception {
        final var cursor = mock(ManagedCursor.class);
        doAnswer(invocation -> {
            ((AsyncCallbacks.OpenCursorCallback) invocation.getArgument(1)).openCursorComplete(cursor, null);
            return null;
        }).when(managedLedger).asyncOpenCursor(any(), any(), any());
        doReturn(Map.of()).when(cursor).getProperties();
        doReturn(false).when(cursor).hasMoreEntries();
        deduplication.checkStatus().get(3, TimeUnit.SECONDS);
        assertEquals(String.valueOf(deduplication.getStatus()), "Enabled");

        doReturn(false).when(topic).isDeduplicationEnabled();
        final var deleteAttempts = new AtomicInteger();
        doAnswer(invocation -> {
            final var callback = (AsyncCallbacks.DeleteCursorCallback) invocation.getArgument(1);
            if (deleteAttempts.getAndIncrement() == 0) {
                callback.deleteCursorFailed(new ManagedLedgerException("delete failed"), null);
            } else {
                callback.deleteCursorComplete(null);
            }
            return null;
        }).when(managedLedger).asyncDeleteCursor(any(), any(), any());

        try {
            deduplication.checkStatus().get(3, TimeUnit.SECONDS);
            fail();
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof ManagedLedgerException);
            assertTrue(e.getMessage().contains("delete failed"));
        }
        assertEquals(String.valueOf(deduplication.getStatus()), "Failed");

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertEquals(String.valueOf(deduplication.getStatus()), "Disabled"));
        verify(managedLedger, times(2)).asyncDeleteCursor(any(), any(), any());
    }

    @Test
    public void checkStatusRetriesFailedInitialDisableAutomatically() throws Exception {
        doReturn(false).when(topic).isDeduplicationEnabled();
        final var deleteCallback = new AtomicReference<AsyncCallbacks.DeleteCursorCallback>();
        final var deleteAttempts = new AtomicInteger();
        doAnswer(invocation -> {
            final var callback = (AsyncCallbacks.DeleteCursorCallback) invocation.getArgument(1);
            deleteCallback.set(callback);
            if (deleteAttempts.getAndIncrement() > 0) {
                callback.deleteCursorComplete(null);
            }
            return null;
        }).when(managedLedger).asyncDeleteCursor(any(), any(), any());

        deduplication.checkStatus().get(3, TimeUnit.SECONDS);
        assertEquals(String.valueOf(deduplication.getStatus()), "Removing");
        deleteCallback.get().deleteCursorFailed(new ManagedLedgerException("delete failed"), null);
        assertEquals(String.valueOf(deduplication.getStatus()), "Failed");

        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertEquals(String.valueOf(deduplication.getStatus()), "Disabled"));
        verify(managedLedger, times(2)).asyncDeleteCursor(any(), any(), any());
    }
}
