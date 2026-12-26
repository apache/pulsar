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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.pulsar.common.protocol.Commands.serializeMetadataAndPayload;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.EventLoopGroup;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.AbstractReplicator.State;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator.InFlightTask;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.SendCallback;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class GeoShadowReplicatorUnsentEntryCleanupTest {

    @DataProvider
    public Object[][] failureKinds() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "failureKinds")
    public void testGeoSchemaPreparationFailureReleasesUnsentSuffix(boolean error) throws Exception {
        ReplicatorFixture fixture = newReplicatorFixture();
        SchemaFailingGeoReplicator replicator = new SchemaFailingGeoReplicator(fixture, error);
        ProducerImpl producer = mock(ProducerImpl.class);
        replicator.startForTest(producer);

        List<EntryFixture> entries = entries();
        try {
            ReadRequest request = requestRead(fixture, replicator);
            request.callback.readEntriesComplete(entryList(entries), request.context);

            assertThat(replicator.getState()).isEqualTo(State.Started);
            assertUnsentSuffixReleased(entries, request.inFlightTask());
            SendCallback callback = capturedCallback(producer);
            verify(entries.get(0).entry, never()).release();

            callback.sendComplete(null, null);

            assertSubmittedEntryCompleted(entries.get(0));
        } finally {
            entries.forEach(EntryFixture::releaseBuffer);
        }
    }

    @Test(dataProvider = "failureKinds")
    public void testShadowPreSendFailureReleasesUnsentSuffix(boolean error) throws Exception {
        ReplicatorFixture fixture = newReplicatorFixture();
        TestShadowReplicator replicator = new TestShadowReplicator(fixture);
        ProducerImpl producer = mock(ProducerImpl.class);
        replicator.startForTest(producer);

        List<EntryFixture> entries = entries();
        when(entries.get(1).entry.getLedgerId()).thenThrow(error
                ? new AssertionError("pre-send metadata failure")
                : new IllegalStateException("pre-send metadata failure"));
        try {
            ReadRequest request = requestRead(fixture, replicator);
            request.callback.readEntriesComplete(entryList(entries), request.context);

            assertThat(replicator.getState()).isEqualTo(State.Started);
            assertUnsentSuffixReleased(entries, request.inFlightTask());
            SendCallback callback = capturedCallback(producer);
            verify(entries.get(0).entry, never()).release();

            callback.sendComplete(null, null);

            assertSubmittedEntryCompleted(entries.get(0));
        } finally {
            entries.forEach(EntryFixture::releaseBuffer);
        }
    }

    @DataProvider
    public Object[][] replicationQueues() {
        return new Object[][] {{true, 1}, {false, 1}, {true, 1000}, {false, 1000}};
    }

    @Test(dataProvider = "replicationQueues")
    public void testFinalAckResumesReadsAfterBackpressure(boolean geo, int queueSize) throws Exception {
        ReplicatorFixture fixture = newReplicatorFixture();
        fixture.brokerService.pulsar().getConfiguration().setReplicationProducerQueueSize(queueSize);
        ProducerImpl<?> producer = mock(ProducerImpl.class);
        when(producer.isWritable()).thenReturn(true);
        PersistentReplicator replicator;
        if (geo) {
            // Only the first entry is sent, before the fixture's second schema lookup would fail.
            SchemaFailingGeoReplicator geoReplicator = new SchemaFailingGeoReplicator(fixture, false);
            geoReplicator.startForTest(producer);
            replicator = geoReplicator;
        } else {
            TestShadowReplicator shadowReplicator = new TestShadowReplicator(fixture);
            shadowReplicator.startForTest(producer);
            replicator = shadowReplicator;
        }

        EntryFixture entry = entry(0);
        try {
            ReadRequest request = requestRead(fixture, replicator);
            when(producer.isWritable()).thenReturn(false);
            request.callback.readEntriesComplete(List.of(entry.entry), request.context);
            SendCallback callback = capturedCallback(producer);
            assertThat(replicator.getPermitsIfNoPendingRead()).isEqualTo(queueSize - 1);
            verify(fixture.executor, never()).execute(any(Runnable.class));
            verify(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

            // Deliver the ACK only after the batch has paused without requesting another read.
            when(producer.isWritable()).thenReturn(true);
            callback.sendComplete(null, null);
            assertThat(replicator.getPermitsIfNoPendingRead()).isEqualTo(queueSize);

            verify(fixture.executor, never()).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
            ArgumentCaptor<Runnable> resume = ArgumentCaptor.forClass(Runnable.class);
            verify(fixture.executor).execute(resume.capture());
            resume.getValue().run();
            verify(fixture.cursor, times(2)).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());
        } finally {
            entry.releaseBuffer();
        }
    }

    @Test
    public void testCompletedExceptionalSchemaSchedulesRetryWithoutImmediateRead() throws Exception {
        ReplicatorFixture fixture = newReplicatorFixture();
        ExceptionallyCompletedSchemaGeoReplicator replicator = new ExceptionallyCompletedSchemaGeoReplicator(fixture);
        ProducerImpl<?> producer = mock(ProducerImpl.class);
        replicator.startForTest(producer);
        EntryFixture entry = entry(0);
        try {
            ReadRequest request = requestRead(fixture, replicator);
            request.callback.readEntriesComplete(List.of(entry.entry), request.context);

            assertThat(replicator.schemaRequests.get()).isOne();
            assertThat(replicator.retryDelays.get()).isOne();
            verify(fixture.cursor, times(1)).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());
            verify(fixture.executor).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
            verify(producer, never()).sendAsync(any(), any());
            verify(entry.entry, times(1)).release();
            assertThat(request.inFlightTask().isDone()).isTrue();
        } finally {
            entry.releaseBuffer();
        }
    }

    @DataProvider
    public Object[][] failingBatches() {
        // the replicator type, the number of entries sent before the entry that fails
        return new Object[][] {{false, 0}, {false, 1}, {true, 0}, {true, 1}};
    }

    @Test(dataProvider = "failingBatches")
    public void testRetryDelayGrowsWhileAnEntryKeepsFailing(boolean shadow, int sentEntries) throws Exception {
        try (RetryFixture fixture = new RetryFixture(shadow)) {
            for (int expectedSeconds : new int[] {1, 2, 4, 8, 16, 32, 60, 60}) {
                fixture.completeReadWithFailingEntry(sentEntries);
                fixture.runRetryScheduledAfter(expectedSeconds);
            }
        }
    }

    @Test
    public void testRetryDelayGrowsWhileAsyncSchemaLookupKeepsFailing() throws Exception {
        try (RetryFixture fixture = new RetryFixture(false)) {
            for (int expectedSeconds : new int[] {1, 2, 4, 8}) {
                CompletableFuture<SchemaInfo> schemaLookup = new CompletableFuture<>();
                fixture.geoReplicator().schemaLookup = schemaLookup;
                fixture.completeRead(entry(0));
                assertThat(fixture.retries).as("scheduled retries").isEmpty();

                schemaLookup.completeExceptionally(new IllegalStateException("schema lookup failed"));

                fixture.runRetryScheduledAfter(expectedSeconds);
            }
        }
    }

    @Test(dataProvider = "replicatorTypes")
    public void testRetryDelayDoesNotGrowForReadsBeforeThePendingRetry(boolean shadow) throws Exception {
        try (RetryFixture fixture = new RetryFixture(shadow)) {
            fixture.completeReadWithFailingEntry(8);
            // Each acknowledgement resumes the reads before the retry, and the same entry fails again.
            for (SendCallback acknowledgement : fixture.sendCallbacks()) {
                acknowledgement.sendComplete(null, null);
                fixture.completeReadWithFailingEntry(0);
            }

            fixture.runRetryScheduledAfter(1);
            fixture.completeReadWithFailingEntry(0);
            fixture.runRetryScheduledAfter(2);
        }
    }

    @DataProvider
    public Object[][] replicatorTypes() {
        return new Object[][] {{false}, {true}};
    }

    @DataProvider
    public Object[][] successfulBatches() {
        // the replicator type, whether the replicator discards the batch or sends it
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "successfulBatches")
    public void testRetryDelayShrinksWithEachSuccessfulBatch(boolean shadow, boolean discarded) throws Exception {
        try (RetryFixture fixture = new RetryFixture(shadow)) {
            for (int expectedSeconds : new int[] {1, 2, 4, 8}) {
                fixture.completeReadWithFailingEntry(0);
                fixture.runRetryScheduledAfter(expectedSeconds);
            }

            // from 16 seconds to 4 seconds
            fixture.completeSuccessfulReads(2, discarded);
            fixture.completeReadWithFailingEntry(0);
            fixture.runRetryScheduledAfter(4);

            // from 8 seconds to the minimum
            fixture.completeSuccessfulReads(4, discarded);
            fixture.completeReadWithFailingEntry(0);
            fixture.runRetryScheduledAfter(1);
        }
    }

    private static ReadRequest requestRead(ReplicatorFixture fixture, PersistentReplicator replicator) {
        List<ReadRequest> requests = new ArrayList<>();
        doAnswer(invocation -> {
            requests.add(new ReadRequest(invocation.getArgument(2), invocation.getArgument(3)));
            return null;
        }).when(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());

        replicator.readMoreEntries();

        assertThat(requests).hasSize(1);
        return requests.get(0);
    }

    private static SendCallback capturedCallback(ProducerImpl<?> producer) {
        ArgumentCaptor<SendCallback> callbackCaptor = ArgumentCaptor.forClass(SendCallback.class);
        verify(producer).sendAsync(any(), callbackCaptor.capture());
        return callbackCaptor.getValue();
    }

    private static void assertUnsentSuffixReleased(List<EntryFixture> entries, InFlightTask task) {
        verify(entries.get(1).entry, times(1)).release();
        verify(entries.get(2).entry, times(1)).release();
        assertThat(task.getCompletedEntries()).isEqualTo(2);
        assertThat(task.isSubmissionComplete()).isTrue();
        assertThat(task.isDone()).isFalse();
    }

    private static void assertSubmittedEntryCompleted(EntryFixture entry) {
        verify(entry.entry, times(1)).release();
        // The final ACK may immediately start another read and recycle the now-complete task.
    }

    private static List<EntryFixture> entries() {
        return List.of(entry(0), entry(1), entry(2));
    }

    private static List<Entry> entryList(List<EntryFixture> entries) {
        return entries.stream().map(entry -> entry.entry).toList();
    }

    private static EntryFixture entry(long entryId) {
        ByteBuf payload = Unpooled.copiedBuffer("message-" + entryId, UTF_8);
        MessageMetadata metadata = new MessageMetadata()
                .setSequenceId(entryId)
                .setProducerName("test-producer")
                .setPublishTime(1);
        ByteBuf headersAndPayload = serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
        payload.release();

        Entry entry = mock(Entry.class);
        when(entry.getLedgerId()).thenReturn(1L);
        when(entry.getEntryId()).thenReturn(entryId);
        when(entry.getPosition()).thenReturn(PositionFactory.create(1, entryId));
        when(entry.getLength()).thenReturn(headersAndPayload.readableBytes());
        when(entry.getDataBuffer()).thenReturn(headersAndPayload);
        return new EntryFixture(entry, headersAndPayload);
    }

    @SuppressWarnings("unchecked")
    private static ReplicatorFixture newReplicatorFixture() throws Exception {
        ServiceConfiguration configuration = new ServiceConfiguration();
        configuration.setClusterName("local");
        configuration.setReplicationProducerQueueSize(1000);
        configuration.setDispatcherMaxReadBatchSize(1000);
        configuration.setDispatcherMaxReadSizeBytes(1024 * 1024);

        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(configuration);
        when(pulsar.getConfig()).thenReturn(configuration);
        when(pulsar.getClient()).thenReturn(mock(PulsarClientImpl.class));
        when(pulsar.getAdminClient()).thenReturn(mock(PulsarAdmin.class));

        BrokerService brokerService = mock(BrokerService.class);
        when(brokerService.pulsar()).thenReturn(pulsar);
        when(brokerService.getPulsar()).thenReturn(pulsar);
        EventLoopGroup executor = mock(EventLoopGroup.class);
        when(brokerService.executor()).thenReturn(executor);

        ProducerBuilder<byte[]> producerBuilder = mock(ProducerBuilder.class);
        when(producerBuilder.topic(any())).thenReturn(producerBuilder);
        when(producerBuilder.messageRoutingMode(any(MessageRoutingMode.class))).thenReturn(producerBuilder);
        when(producerBuilder.enableBatching(anyBoolean())).thenReturn(producerBuilder);
        when(producerBuilder.sendTimeout(anyInt(), any(TimeUnit.class))).thenReturn(producerBuilder);
        when(producerBuilder.maxPendingMessages(anyInt())).thenReturn(producerBuilder);
        when(producerBuilder.producerName(any())).thenReturn(producerBuilder);

        PulsarClientImpl replicationClient = mock(PulsarClientImpl.class);
        when(replicationClient.newProducer(any(Schema.class))).thenReturn(producerBuilder);

        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn("persistent://prop/ns/replicator-cleanup");
        when(topic.getReplicatorPrefix()).thenReturn("pulsar.repl");
        when(topic.getBrokerService()).thenReturn(brokerService);
        when(topic.getMaxReadPosition()).thenReturn(PositionFactory.create(1, 10000));

        ManagedCursor cursor = mock(ManagedCursor.class);
        when(cursor.getName()).thenReturn("pulsar.repl.remote");
        when(cursor.getReadPosition()).thenReturn(PositionFactory.create(1, 1));

        return new ReplicatorFixture(topic, cursor, brokerService, replicationClient, mock(PulsarAdmin.class),
                executor);
    }

    private record ReadRequest(ReadEntriesCallback callback, Object context) {
        private InFlightTask inFlightTask() {
            return (InFlightTask) context;
        }
    }

    private record EntryFixture(Entry entry, ByteBuf data) {
        private void releaseBuffer() {
            data.release(data.refCnt());
        }
    }

    private record ReplicatorFixture(PersistentTopic topic, ManagedCursor cursor, BrokerService brokerService,
                                     PulsarClientImpl replicationClient, PulsarAdmin replicationAdmin,
                                     EventLoopGroup executor) {
    }

    private record ScheduledRetry(Runnable command, long delayMillis) {
    }

    /** Completes the reads of a replicator and runs its scheduled retries, one at a time on the test thread. */
    private static final class RetryFixture implements AutoCloseable {
        private final Queue<ReadRequest> reads = new ArrayDeque<>();
        private final Queue<ScheduledRetry> retries = new ArrayDeque<>();
        private final List<EntryFixture> entries = new ArrayList<>();
        private final ProducerImpl<?> producer = mock(ProducerImpl.class);
        private final PersistentReplicator replicator;

        private RetryFixture(boolean shadow) throws Exception {
            ReplicatorFixture fixture = newReplicatorFixture();
            when(producer.isWritable()).thenReturn(true);
            doAnswer(invocation -> {
                reads.add(new ReadRequest(invocation.getArgument(2), invocation.getArgument(3)));
                return null;
            }).when(fixture.cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());
            doAnswer(invocation -> {
                invocation.<Runnable>getArgument(0).run();
                return null;
            }).when(fixture.executor).execute(any(Runnable.class));
            doAnswer(invocation -> {
                retries.add(new ScheduledRetry(invocation.getArgument(0), invocation.getArgument(1)));
                return null;
            }).when(fixture.executor).schedule(any(Runnable.class), anyLong(), eq(TimeUnit.MILLISECONDS));
            if (shadow) {
                TestShadowReplicator shadowReplicator = new TestShadowReplicator(fixture);
                shadowReplicator.startForTest(producer);
                replicator = shadowReplicator;
            } else {
                TestGeoReplicator geoReplicator = new TestGeoReplicator(fixture);
                geoReplicator.startForTest(producer);
                replicator = geoReplicator;
            }
            replicator.readMoreEntries();
        }

        private TestGeoReplicator geoReplicator() {
            return (TestGeoReplicator) replicator;
        }

        private void completeRead(EntryFixture... batch) {
            entries.addAll(List.of(batch));
            assertThat(reads).as("pending reads").hasSize(1);
            ReadRequest read = reads.remove();
            read.callback.readEntriesComplete(entryList(List.of(batch)), read.context);
        }

        /** The producer does not acknowledge the entries that are sent before the failing entry. */
        private void completeReadWithFailingEntry(int sentEntries) {
            EntryFixture[] batch = new EntryFixture[sentEntries + 1];
            for (int i = 0; i <= sentEntries; i++) {
                batch[i] = entry(i);
            }
            when(batch[sentEntries].entry.getLedgerId()).thenThrow(new IllegalStateException("entry always fails"));
            completeRead(batch);
        }

        private List<SendCallback> sendCallbacks() {
            ArgumentCaptor<SendCallback> callbacks = ArgumentCaptor.forClass(SendCallback.class);
            verify(producer, atLeastOnce()).sendAsync(any(), callbacks.capture());
            return callbacks.getAllValues();
        }

        private void completeSuccessfulReads(int count, boolean discarded) {
            doAnswer(invocation -> {
                invocation.<SendCallback>getArgument(1).sendComplete(null, null);
                return null;
            }).when(producer).sendAsync(any(), any());
            clearInvocations(producer);
            // The entries are older than 1 second, so the replicator discards them with this TTL. 0 disables the TTL.
            replicator.updateMessageTTL(discarded ? 1 : 0);
            for (int i = 0; i < count; i++) {
                completeRead(entry(i));
            }
            replicator.updateMessageTTL(0);
            verify(producer, times(discarded ? 0 : count)).sendAsync(any(), any());
            assertThat(retries).as("scheduled retries").isEmpty();
        }

        private void runRetryScheduledAfter(int expectedSeconds) {
            assertThat(reads).as("reads before the retry").isEmpty();
            assertThat(retries).as("scheduled retries").hasSize(1);
            ScheduledRetry retry = retries.remove();
            // The backoff has a jitter of 5% in both directions.
            assertThat(retry.delayMillis).as("retry delay")
                    .isBetween(expectedSeconds * 950L, expectedSeconds * 1050L);
            retry.command.run();
        }

        @Override
        public void close() {
            entries.forEach(EntryFixture::releaseBuffer);
        }
    }

    private static final class TestGeoReplicator extends GeoPersistentReplicator {
        private CompletableFuture<SchemaInfo> schemaLookup = CompletableFuture.completedFuture(null);

        private TestGeoReplicator(ReplicatorFixture fixture) throws PulsarServerException {
            super(fixture.topic, fixture.cursor, "local", "remote", fixture.brokerService, fixture.replicationClient,
                    fixture.replicationAdmin);
        }

        @Override
        protected void startProducer() {
            // The test installs a mock producer after construction.
        }

        private void startForTest(ProducerImpl<?> producer) {
            this.producer = producer;
            this.state = State.Started;
        }

        @Override
        protected CompletableFuture<SchemaInfo> getSchemaInfo(MessageImpl msg) {
            return schemaLookup;
        }
    }

    private static final class SchemaFailingGeoReplicator extends GeoPersistentReplicator {
        private final AtomicInteger schemaRequests = new AtomicInteger();
        private final boolean error;

        private SchemaFailingGeoReplicator(ReplicatorFixture fixture, boolean error) throws PulsarServerException {
            super(fixture.topic, fixture.cursor, "local", "remote", fixture.brokerService, fixture.replicationClient,
                    fixture.replicationAdmin);
            this.error = error;
        }

        @Override
        protected void startProducer() {
            // The test installs a mock producer after construction.
        }

        private void startForTest(ProducerImpl producer) {
            this.producer = producer;
            this.state = State.Started;
        }

        @Override
        protected CompletableFuture<SchemaInfo> getSchemaInfo(MessageImpl msg) {
            if (schemaRequests.incrementAndGet() == 2) {
                if (error) {
                    throw new AssertionError("schema preparation failed");
                }
                throw new IllegalStateException("schema preparation failed");
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class TestShadowReplicator extends ShadowReplicator {
        private TestShadowReplicator(ReplicatorFixture fixture) throws PulsarServerException {
            super("persistent://prop/ns/shadow", fixture.topic, fixture.cursor, fixture.brokerService,
                    fixture.replicationClient, fixture.replicationAdmin);
        }

        @Override
        protected void startProducer() {
            // The test installs a mock producer after construction.
        }

        private void startForTest(ProducerImpl producer) {
            this.producer = producer;
            this.state = State.Started;
        }
    }

    private static final class ExceptionallyCompletedSchemaGeoReplicator extends GeoPersistentReplicator {
        private final AtomicInteger schemaRequests = new AtomicInteger();
        private final AtomicInteger retryDelays = new AtomicInteger();

        private ExceptionallyCompletedSchemaGeoReplicator(ReplicatorFixture fixture) throws PulsarServerException {
            super(fixture.topic, fixture.cursor, "local", "remote", fixture.brokerService, fixture.replicationClient,
                    fixture.replicationAdmin);
        }

        @Override
        protected void startProducer() {
            // The test installs a mock producer after construction.
        }

        private void startForTest(ProducerImpl producer) {
            this.producer = producer;
            this.state = State.Started;
        }

        @Override
        protected CompletableFuture<SchemaInfo> getSchemaInfo(MessageImpl msg) {
            schemaRequests.incrementAndGet();
            return CompletableFuture.failedFuture(new IllegalStateException("schema lookup failed"));
        }

        @Override
        protected long delayReadRetry() {
            retryDelays.incrementAndGet();
            return super.delayReadRetry();
        }
    }
}
