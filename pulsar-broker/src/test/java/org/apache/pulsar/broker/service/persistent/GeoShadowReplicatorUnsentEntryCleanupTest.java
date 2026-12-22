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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Answers.RETURNS_SELF;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.EventLoopGroup;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator.InFlightTask;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.SendCallback;
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * An unexpected exception while a replicator handles one entry of a read batch must not strand that entry and the
 * entries after it.
 */
@Test(groups = "broker-replication")
public class GeoShadowReplicatorUnsentEntryCleanupTest {

    private static final int BATCH_SIZE = 5;

    @DataProvider
    public Object[][] failures() {
        return new Object[][] {{new IllegalArgumentException("unexpected")}, {new AssertionError("unexpected")}};
    }

    @Test
    public void testGeoReplicatorMarkerErrorReleasesUnsentEntries() throws Exception {
        Fixture fixture = new Fixture();
        TestGeoReplicator replicator = new TestGeoReplicator(fixture, null);
        doThrow(new AssertionError("unexpected")).when(fixture.topic)
                .receivedReplicatedSubscriptionMarker(any(), anyInt(), any());

        List<Entry> entries = entriesWithMarker();

        assertUnsentEntriesReleasedAndRetried(fixture, replicator, entries);
        assertThat(entries.get(0).getDataBuffer().refCnt()).as("references to the sent entry").isZero();
    }

    @Test
    public void testGeoReplicatorSkipsMarkerThatCannotBeHandled() throws Exception {
        Fixture fixture = new Fixture();
        TestGeoReplicator replicator = new TestGeoReplicator(fixture, null);
        doThrow(new IndexOutOfBoundsException("malformed marker")).when(fixture.topic)
                .receivedReplicatedSubscriptionMarker(any(), anyInt(), any());
        replicator.readMoreEntries();
        InFlightTask task = fixture.lastRead();
        List<Entry> entries = entriesWithMarker();

        replicator.readEntriesComplete(entries, task);

        Entry marker = entries.get(1);
        verify(fixture.cursor).asyncDelete(eq(marker.getPosition()), any(), any());
        verify(marker).release();
        assertThat(marker.getDataBuffer().refCnt()).as("references to the marker").isZero();
        verify(fixture.producer, times(BATCH_SIZE - 1)).sendAsync(any(), any());
        assertThat(task.getCompletedEntries()).as("completed entries").isEqualTo(1);
        verify(fixture.cursor, never()).rewind();

        fixture.sentPayloads.forEach(ByteBuf::release);
        entries.stream().filter(entry -> entry != marker).forEach(Entry::release);
    }

    @Test
    public void testGeoReplicatorSchemaErrorReleasesUnsentEntries() throws Exception {
        Fixture fixture = new Fixture();
        // getSchemaInfo returns a failed future for a RuntimeException, so only an Error gets out of it.
        TestGeoReplicator replicator = new TestGeoReplicator(fixture, new AssertionError("unexpected"));

        List<Entry> entries = entries(BATCH_SIZE);
        assertUnsentEntriesReleasedAndRetried(fixture, replicator, entries);
        assertThat(entries.get(0).getDataBuffer().refCnt()).as("references to the sent entry").isZero();
    }

    @Test(dataProvider = "failures")
    public void testShadowReplicatorFailureReleasesUnsentEntries(Throwable failure) throws Exception {
        Fixture fixture = new Fixture();
        TestShadowReplicator replicator = new TestShadowReplicator(fixture);
        List<Entry> entries = entries(BATCH_SIZE);
        when(entries.get(1).getLedgerId()).thenThrow(failure);

        assertUnsentEntriesReleasedAndRetried(fixture, replicator, entries);
        releaseLeakedReference(entries.get(0));
    }

    @DataProvider
    public Object[][] replicatorTypes() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "replicatorTypes")
    public void testSendThatThrowsAfterItsCallbackReleasesTheEntryOnce(boolean shadow) throws Exception {
        Fixture fixture = new Fixture();
        PersistentReplicator replicator = newReplicator(fixture, shadow);
        doAnswer(invocation -> {
            invocation.getArgument(1, SendCallback.class).sendComplete(null, null);
            throw new IllegalStateException("unexpected");
        }).when(fixture.producer).sendAsync(any(), any());
        List<Entry> entries = entries(BATCH_SIZE);
        replicator.readMoreEntries();
        InFlightTask task = fixture.lastRead();

        replicator.readEntriesComplete(entries, task);

        for (Entry entry : entries) {
            verify(entry).release();
        }
        assertThat(task.getCompletedEntries()).as("completed entries").isEqualTo(BATCH_SIZE);
        if (shadow) {
            releaseLeakedReference(entries.get(0));
        } else {
            // The mocked producer did not release the payload of the first entry.
            entries.get(0).getDataBuffer().release();
        }
    }

    @Test(dataProvider = "replicatorTypes")
    public void testFailedSendReleasesTheEntryWhenTheProducerIsGone(boolean shadow) throws Exception {
        Fixture fixture = new Fixture();
        PersistentReplicator replicator = newReplicator(fixture, shadow);
        doAnswer(invocation -> {
            ByteBuf payload = invocation.getArgument(0, MessageImpl.class).getDataBuffer();
            clearProducer(replicator);
            invocation.getArgument(1, SendCallback.class)
                    .sendComplete(new PulsarClientException.AlreadyClosedException("closed"), null);
            payload.release();
            return null;
        }).when(fixture.producer).sendAsync(any(), any());
        replicator.readMoreEntries();
        InFlightTask task = fixture.lastRead();
        List<Entry> entries = entries(BATCH_SIZE);

        replicator.readEntriesComplete(entries, task);

        for (Entry entry : entries) {
            verify(entry).release();
        }
        // The batch gave back its permits. The next read uses one permit while there is no producer.
        assertThat(replicator.hasPendingRead()).as("the entries are read again").isTrue();
        assertThat(replicator.getInflightMessagesCount()).as("entries in flight").isEqualTo(1);
        verify(fixture.cursor).rewind();
        if (shadow) {
            releaseLeakedReference(entries.get(0));
        } else {
            assertThat(entries.get(0).getDataBuffer().refCnt()).as("references to the failed entry").isZero();
        }
    }

    @Test(dataProvider = "replicatorTypes")
    public void testMissingProducerReleasesTheEntries(boolean shadow) throws Exception {
        Fixture fixture = new Fixture();
        PersistentReplicator replicator = newReplicator(fixture, shadow);
        replicator.readMoreEntries();
        InFlightTask task = fixture.lastRead();
        List<Entry> entries = entries(BATCH_SIZE);
        clearProducer(replicator);

        replicator.readEntriesComplete(entries, task);

        for (Entry entry : entries) {
            verify(entry).release();
            assertThat(entry.getDataBuffer().refCnt()).as("references to an unsent entry").isZero();
        }
        assertThat(replicator.getInflightMessagesCount()).as("entries in flight").isZero();
        verify(fixture.cursor).rewind();
        assertThat(replicator.getStats().getMsgOutCount()).as("messages counted as sent").isZero();
    }

    @Test(dataProvider = "replicatorTypes")
    public void testRejectedRetryReleasesUnsentEntries(boolean shadow) throws Exception {
        Fixture fixture = new Fixture();
        PersistentReplicator replicator = newReplicator(fixture, shadow);
        replicator.readMoreEntries();
        InFlightTask task = fixture.lastRead();
        List<Entry> entries = entries(BATCH_SIZE);
        when(entries.get(1).getLength()).thenThrow(new IllegalStateException("unexpected"));
        doThrow(new RejectedExecutionException("shutting down")).when(fixture.executor)
                .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));

        // The replicator does not read more after the batch, because that also schedules on the executor.
        when(fixture.producer.isWritable()).thenReturn(false);

        replicator.readEntriesComplete(entries, task);

        for (Entry entry : entries.subList(1, BATCH_SIZE)) {
            verify(entry).release();
            assertThat(entry.getDataBuffer().refCnt()).as("references to an unsent entry").isZero();
        }
        assertThat(task.getCompletedEntries()).as("completed entries").isEqualTo(BATCH_SIZE - 1);
        fixture.sentPayloads.forEach(ByteBuf::release);
        entries.get(0).getDataBuffer().release();
    }

    @DataProvider
    public Object[][] readsInProgress() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    /**
     * A read that started before the failure ends after it. Its result must be discarded and the cursor must be rewound
     * again, because a read can move the read position past the unsent entries even when it fails.
     */
    @Test(dataProvider = "readsInProgress")
    public void testReadInProgressIsDiscardedAfterFailure(boolean shadow, boolean readFails) throws Exception {
        Fixture fixture = new Fixture();
        PersistentReplicator replicator = newReplicator(fixture, shadow);
        replicator.readMoreEntries();
        InFlightTask task = fixture.lastRead();
        List<Entry> entries = entries(BATCH_SIZE);
        when(entries.get(1).getLength()).thenAnswer(__ -> {
            replicator.readMoreEntries();
            throw new IllegalStateException("unexpected");
        });

        replicator.readEntriesComplete(entries, task);

        InFlightTask readInProgress = fixture.lastRead();
        assertThat(readInProgress).as("the second read").isNotSameAs(task);
        verify(fixture.cursor).rewind();

        if (readFails) {
            replicator.readEntriesFailed(new ManagedLedgerException("read failed"), readInProgress);
        } else {
            List<Entry> nextEntries = entries(BATCH_SIZE);
            replicator.readEntriesComplete(nextEntries, readInProgress);
            for (Entry entry : nextEntries) {
                verify(entry).release();
            }
        }

        assertThat(readInProgress.isDone()).as("the read in progress is done").isTrue();
        verify(fixture.producer, times(1)).sendAsync(any(), any());
        verify(fixture.cursor, times(2)).rewind();
        fixture.sentPayloads.forEach(ByteBuf::release);
        entries.get(0).getDataBuffer().release();
    }

    private static PersistentReplicator newReplicator(Fixture fixture, boolean shadow) throws Exception {
        return shadow ? new TestShadowReplicator(fixture) : new TestGeoReplicator(fixture, null);
    }

    private static void clearProducer(PersistentReplicator replicator) {
        if (replicator instanceof TestShadowReplicator shadowReplicator) {
            shadowReplicator.clearProducer();
        } else {
            ((TestGeoReplicator) replicator).clearProducer();
        }
    }

    /**
     * Completes a read whose second entry fails. The first entry is sent, the others must be released and read again.
     */
    private static void assertUnsentEntriesReleasedAndRetried(Fixture fixture, PersistentReplicator replicator,
                                                              List<Entry> entries) {
        int permits = replicator.getPermitsIfNoPendingRead();
        replicator.readMoreEntries();
        InFlightTask task = fixture.lastRead();

        replicator.readEntriesComplete(entries, task);

        // Only the entry that was handed to the producer stays in flight.
        assertThat(replicator.getInflightMessagesCount()).as("entries in flight").isEqualTo(1);
        assertThat(replicator.getPermitsIfNoPendingRead()).as("permits").isEqualTo(permits - 1);
        verify(entries.get(0), never()).release();
        for (Entry entry : entries.subList(1, entries.size())) {
            verify(entry).release();
            assertThat(entry.getDataBuffer().refCnt()).as("references to an unsent entry").isZero();
        }
        // The unsent entries become readable again, but the read waits for the backoff.
        verify(fixture.cursor).rewind();
        verify(fixture.cursor, times(1)).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

        Runnable retry = fixture.scheduledTasks.get(0);
        retry.run();

        verify(fixture.cursor, times(2)).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());
        assertThat(fixture.lastRead()).as("the retry is a new read").isNotSameAs(task);

        // The producer still owns the first entry and completes it once.
        ArgumentCaptor<SendCallback> callback = ArgumentCaptor.forClass(SendCallback.class);
        verify(fixture.producer).sendAsync(any(), callback.capture());
        fixture.sentPayloads.forEach(ByteBuf::release);
        callback.getValue().sendComplete(null, null);
        verify(entries.get(0)).release();
        assertThat(task.isDone()).as("the read batch is done").isTrue();
    }

    /**
     * ShadowReplicator retains a sent entry once more than it releases it, until the backport of #25732 is merged.
     */
    private static void releaseLeakedReference(Entry sentEntry) {
        ByteBuf buffer = sentEntry.getDataBuffer();
        assertThat(buffer.refCnt()).as("references to the sent entry").isLessThanOrEqualTo(1);
        if (buffer.refCnt() == 1) {
            buffer.release();
        }
    }

    private static List<Entry> entriesWithMarker() {
        List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < BATCH_SIZE; i++) {
            entries.add(entry(i, i == 1 ? MarkerType.REPLICATED_SUBSCRIPTION_UPDATE_VALUE : null));
        }
        return entries;
    }

    private static List<Entry> entries(int count) {
        List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            entries.add(entry(i, null));
        }
        return entries;
    }

    private static Entry entry(long entryId, Integer markerType) {
        MessageMetadata metadata = new MessageMetadata()
                .setProducerName("producer")
                .setSequenceId(entryId)
                .setPublishTime(System.currentTimeMillis());
        if (markerType != null) {
            metadata.setReplicatedFrom("remote").setMarkerType(markerType);
        }
        ByteBuf payload = Unpooled.wrappedBuffer(new byte[] {1});
        ByteBuf headersAndPayload =
                Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
        payload.release();

        Entry entry = mock(Entry.class);
        when(entry.getLedgerId()).thenReturn(1L);
        when(entry.getEntryId()).thenReturn(entryId);
        when(entry.getPosition()).thenReturn(PositionFactory.create(1, entryId));
        when(entry.getLength()).thenReturn(headersAndPayload.readableBytes());
        when(entry.getDataBuffer()).thenReturn(headersAndPayload);
        when(entry.release()).thenAnswer(__ -> headersAndPayload.release());
        return entry;
    }

    private static class Fixture {
        private final List<Runnable> scheduledTasks = new ArrayList<>();
        private final List<ByteBuf> sentPayloads = new ArrayList<>();
        private final PersistentTopic topic = mock(PersistentTopic.class);
        private final ManagedCursor cursor = mock(ManagedCursor.class);
        private final EventLoopGroup executor = mock(EventLoopGroup.class);
        private final BrokerService brokerService = mock(BrokerService.class);
        private final PulsarClientImpl replicationClient = mock(PulsarClientImpl.class);
        private final ProducerImpl<?> producer = mock(ProducerImpl.class);

        @SuppressWarnings("unchecked")
        private Fixture() throws Exception {
            ServiceConfiguration config = new ServiceConfiguration();
            config.setClusterName("local");
            PulsarService pulsar = mock(PulsarService.class);
            when(pulsar.getConfiguration()).thenReturn(config);
            when(pulsar.getConfig()).thenReturn(config);
            when(pulsar.getClient()).thenReturn(mock(PulsarClientImpl.class));
            when(pulsar.getAdminClient()).thenReturn(mock(PulsarAdmin.class));

            doAnswer(invocation -> {
                scheduledTasks.add(invocation.getArgument(0));
                return null;
            }).when(executor).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
            when(brokerService.pulsar()).thenReturn(pulsar);
            when(brokerService.getPulsar()).thenReturn(pulsar);
            when(brokerService.executor()).thenReturn(executor);

            when(topic.getName()).thenReturn("persistent://public/default/t1");
            when(topic.getBrokerService()).thenReturn(brokerService);
            when(topic.getReplicatorPrefix()).thenReturn("pulsar.repl");
            when(topic.getMaxReadPosition()).thenReturn(PositionFactory.LATEST);
            when(cursor.getName()).thenReturn("pulsar.repl.remote");
            when(cursor.getReadPosition()).thenReturn(PositionFactory.create(1, 0));
            when(producer.isWritable()).thenReturn(true);
            doAnswer(invocation -> sentPayloads.add(invocation.getArgument(0, MessageImpl.class).getDataBuffer()))
                    .when(producer).sendAsync(any(), any());

            ProducerBuilder<byte[]> producerBuilder = mock(ProducerBuilder.class, RETURNS_SELF);
            when(replicationClient.newProducer(any(Schema.class))).thenReturn(producerBuilder);
        }

        private InFlightTask lastRead() {
            ArgumentCaptor<Object> context = ArgumentCaptor.forClass(Object.class);
            verify(cursor, atLeastOnce())
                    .asyncReadEntriesOrWait(anyInt(), anyLong(), any(), context.capture(), any());
            return (InFlightTask) context.getValue();
        }
    }

    private static class TestGeoReplicator extends GeoPersistentReplicator {
        private final Error secondSchemaLookupFailure;
        private int schemaLookups;

        private TestGeoReplicator(Fixture fixture, Error secondSchemaLookupFailure) throws PulsarServerException {
            super(fixture.topic, fixture.cursor, "local", "remote", fixture.brokerService, fixture.replicationClient);
            this.secondSchemaLookupFailure = secondSchemaLookupFailure;
            this.producer = fixture.producer;
            this.state = State.Started;
        }

        private void clearProducer() {
            this.producer = null;
        }

        @Override
        protected void startProducer() {
            // The constructor sets a mocked producer.
        }

        @Override
        protected CompletableFuture<SchemaInfo> getSchemaInfo(MessageImpl msg) {
            if (++schemaLookups == 2 && secondSchemaLookupFailure != null) {
                throw secondSchemaLookupFailure;
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    private static class TestShadowReplicator extends ShadowReplicator {
        private TestShadowReplicator(Fixture fixture) throws PulsarServerException {
            super("persistent://public/default/shadow", fixture.topic, fixture.cursor, fixture.brokerService,
                    fixture.replicationClient);
            this.producer = fixture.producer;
            this.state = State.Started;
        }

        private void clearProducer() {
            this.producer = null;
        }

        @Override
        protected void startProducer() {
            // The constructor sets a mocked producer.
        }
    }
}
