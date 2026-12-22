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
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.EventLoopGroup;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.AbstractReplicator.State;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator.InFlightTask;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.ProducerBuilderImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.SendCallback;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A replicator that is disconnected because it is idle must start again for every message published later, also when
 * the message arrives during the disconnect. A replicator that has nothing to send must stay disconnected.
 */
@Test(groups = "broker-replication")
public class PersistentReplicatorDisconnectTest {

    @DataProvider
    public Object[][] replicatorTypes() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "replicatorTypes")
    public void testMessageReadBeforeTheDisconnectIsSentAfterTheRestart(boolean shadow) throws Exception {
        Fixture fixture = new Fixture(shadow);
        fixture.publish(1);
        // The disconnect checked the backlog before the message was published.
        doAnswer(__ -> 0L).when(fixture.cursor).getNumberOfEntriesInBacklog(anyBoolean());
        List<CompletableFuture<Void>> disconnect = new ArrayList<>();
        fixture.beforeEntry(0, () -> disconnect.add(fixture.replicator.startDisconnect()));

        fixture.completeRead();
        assertThat(fixture.replicator().getState()).as("state").isEqualTo(State.Disconnecting);
        // A retry can run before the producer is closed.
        fixture.runScheduledTasks();
        fixture.closeFuture.complete(null);

        assertThat(disconnect).singleElement().satisfies(future -> assertThat(future).isCompleted());
        assertThat(fixture.replicator().getState()).as("state").isEqualTo(State.Disconnected);
        fixture.restartAndAssertEverythingIsSentOnce(1);
    }

    @Test(dataProvider = "replicatorTypes")
    public void testRestOfTheBatchIsSentAfterADisconnectInTheMiddle(boolean shadow) throws Exception {
        Fixture fixture = new Fixture(shadow);
        // The disconnect passed its checks before these messages were published. Only the close is left.
        fixture.publish(5);
        fixture.beforeEntry(2, () -> fixture.replicator.startClosingProducer());

        fixture.completeRead();
        assertThat(fixture.sentEntries()).containsExactly(0L, 1L);
        fixture.acknowledgeSends();
        fixture.closeFuture.complete(null);

        assertThat(fixture.replicator().getState()).as("state").isEqualTo(State.Disconnected);
        fixture.restartAndAssertEverythingIsSentOnce(5);
    }

    @Test(dataProvider = "replicatorTypes")
    public void testRestOfTheBatchIsSentAfterASendToTheClosedProducer(boolean shadow) throws Exception {
        Fixture fixture = new Fixture(shadow);
        fixture.publish(5);
        fixture.closeFuture.complete(null);
        // The producer closes between the state check for the first entry and its send.
        fixture.failNextSend(() -> fixture.replicator.startClosingProducer());

        fixture.completeRead();

        assertThat(fixture.sentEntries()).isEmpty();
        assertThat(fixture.replicator().getState()).as("state").isEqualTo(State.Disconnected);
        fixture.restartAndAssertEverythingIsSentOnce(5);
    }

    @Test(dataProvider = "replicatorTypes")
    public void testReadThatFailsWhileDisconnectedIsRetried(boolean shadow) throws Exception {
        Fixture fixture = new Fixture(shadow);
        fixture.closeFuture.complete(null);
        fixture.replicator.startDisconnect();
        fixture.publish(1);

        fixture.failRead();

        assertThat(fixture.replicator().getState()).as("state").isEqualTo(State.Disconnected);
        fixture.restartAndAssertEverythingIsSentOnce(1);
    }

    @Test(dataProvider = "replicatorTypes")
    public void testIdleReplicatorStaysDisconnected(boolean shadow) throws Exception {
        Fixture fixture = new Fixture(shadow);
        fixture.closeFuture.complete(null);

        fixture.replicator.startDisconnect();
        for (int i = 0; i < 5; i++) {
            fixture.replicator().readMoreEntries();
            fixture.runScheduledTasks();
        }

        assertThat(fixture.replicator().getState()).as("state").isEqualTo(State.Disconnected);
        assertThat(fixture.producerStarts).as("producer starts").isZero();
        assertThat(fixture.scheduledTasks).as("retries that are left").isEmpty();

        fixture.publish(1);
        fixture.restartAndAssertEverythingIsSentOnce(1);
    }

    @Test(dataProvider = "replicatorTypes")
    public void testReplicatorDisconnectedWithoutAReadWaitsForMessages(boolean shadow) throws Exception {
        Fixture fixture = new Fixture(shadow);
        fixture.closeFuture.complete(null);
        // The replicator waits for the backoff before it reads again.
        fixture.failRead();

        fixture.replicator.startDisconnect();
        fixture.runScheduledTasks();

        assertThat(fixture.replicator().getState()).as("state").isEqualTo(State.Disconnected);
        assertThat(fixture.producerStarts).as("producer starts").isZero();

        fixture.publish(1);
        fixture.restartAndAssertEverythingIsSentOnce(1);
    }

    @Test(dataProvider = "replicatorTypes")
    public void testReplicatorTerminatedDuringTheDisconnectDoesNotRestart(boolean shadow) throws Exception {
        Fixture fixture = new Fixture(shadow);
        fixture.publish(5);
        fixture.beforeEntry(2, () -> fixture.replicator.startClosingProducer());
        fixture.completeRead();
        int reads = fixture.reads;

        fixture.replicator().terminate();
        fixture.acknowledgeSends();
        fixture.closeFuture.complete(null);
        fixture.runScheduledTasks();

        assertThat(fixture.replicator().getState()).as("state").isEqualTo(State.Terminated);
        assertThat(fixture.producerStarts).as("producer starts").isZero();
        assertThat(fixture.reads).as("reads").isEqualTo(reads);
        assertThat(fixture.scheduledTasks).as("retries that are left").isEmpty();
        fixture.assertEntriesReleased();
    }

    private static Entry entry(long entryId) {
        MessageMetadata metadata = new MessageMetadata()
                .setProducerName("producer")
                .setSequenceId(entryId)
                .setPublishTime(System.currentTimeMillis());
        ByteBuf payload = Unpooled.wrappedBuffer(new byte[] {1});
        ByteBuf serialized =
                Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
        payload.release();
        // The pool reuses a released buffer, which would hide its reference count.
        ByteBuf headersAndPayload = Unpooled.copiedBuffer(serialized);
        serialized.release();

        Entry entry = mock(Entry.class);
        when(entry.getLedgerId()).thenReturn(1L);
        when(entry.getEntryId()).thenReturn(entryId);
        when(entry.getPosition()).thenReturn(PositionFactory.create(1, entryId));
        when(entry.getLength()).thenReturn(headersAndPayload.readableBytes());
        when(entry.getDataBuffer()).thenReturn(headersAndPayload);
        when(entry.release()).thenAnswer(__ -> headersAndPayload.release());
        return entry;
    }

    private record Send(long entryId, SendCallback callback) {
    }

    /**
     * A replicator that is started and waits for messages, with a simulated cursor, remote producer and executor. The
     * test decides when a read completes, a send is acknowledged and the scheduled tasks run.
     */
    private static class Fixture {
        private final ManagedCursor cursor = mock(ManagedCursor.class);
        private final ProducerImpl<byte[]> producer = mock(ProducerImpl.class);
        private final CompletableFuture<Void> closeFuture = new CompletableFuture<>();
        private final TestReplicator replicator;

        private final List<Runnable> scheduledTasks = new ArrayList<>();
        private final List<Entry> readEntries = new ArrayList<>();
        private final List<Send> sends = new ArrayList<>();
        private final Set<Long> deletedEntries = new HashSet<>();
        private long publishedEntries = 0;
        private long readPosition = 0;
        private InFlightTask pendingRead;
        private int pendingReadLimit;
        private int reads = 0;
        private int producerStarts = 0;
        private int payloadsOfProducer = 0;
        private long hookedEntry = -1;
        private Runnable entryHook;
        private Runnable failedSendHook;

        @SuppressWarnings("unchecked")
        private Fixture(boolean shadow) throws Exception {
            ServiceConfiguration config = new ServiceConfiguration();
            config.setClusterName("local");
            PulsarService pulsar = mock(PulsarService.class);
            when(pulsar.getConfiguration()).thenReturn(config);
            when(pulsar.getConfig()).thenReturn(config);
            when(pulsar.getClient()).thenReturn(mock(PulsarClientImpl.class));
            when(pulsar.getAdminClient()).thenReturn(mock(PulsarAdmin.class));

            EventLoopGroup executor = mock(EventLoopGroup.class);
            doAnswer(invocation -> {
                scheduledTasks.add(invocation.getArgument(0));
                return null;
            }).when(executor).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
            doAnswer(invocation -> scheduledTasks.add(invocation.getArgument(0))).when(executor).execute(any());
            BrokerService brokerService = mock(BrokerService.class);
            when(brokerService.pulsar()).thenReturn(pulsar);
            when(brokerService.getPulsar()).thenReturn(pulsar);
            when(brokerService.executor()).thenReturn(executor);

            PersistentTopic topic = mock(PersistentTopic.class);
            when(topic.getName()).thenReturn("persistent://public/default/t1");
            when(topic.getBrokerService()).thenReturn(brokerService);
            when(topic.getReplicatorPrefix()).thenReturn("pulsar.repl");
            when(topic.getMaxReadPosition()).thenReturn(PositionFactory.LATEST);

            simulateCursor();
            simulateProducer();
            ProducerBuilderImpl<byte[]> producerBuilder = mock(ProducerBuilderImpl.class, RETURNS_SELF);
            when(producerBuilder.getConf()).thenReturn(new ProducerConfigurationData());
            when(producerBuilder.createAsync()).thenAnswer(__ -> {
                producerStarts++;
                return CompletableFuture.completedFuture(producer);
            });
            PulsarClientImpl replicationClient = mock(PulsarClientImpl.class);
            when(replicationClient.newProducer(any(Schema.class))).thenReturn(producerBuilder);

            // The constructor starts the replicator.
            replicator = shadow ? new TestShadowReplicator(topic, cursor, brokerService, replicationClient)
                    : new TestGeoReplicator(topic, cursor, brokerService, replicationClient);
            assertThat(replicator().getState()).as("state").isEqualTo(State.Started);
            assertThat(replicator().hasPendingRead()).isTrue();
            producerStarts = 0;
        }

        private void simulateCursor() {
            ManagedLedger ledger = mock(ManagedLedger.class);
            when(ledger.getLastConfirmedEntry())
                    .thenAnswer(__ -> PositionFactory.create(1, publishedEntries - 1));
            when(cursor.getManagedLedger()).thenReturn(ledger);
            when(cursor.getName()).thenReturn("pulsar.repl.remote");
            when(cursor.getReadPosition()).thenAnswer(__ -> PositionFactory.create(1, readPosition));
            when(cursor.getNumberOfEntriesInBacklog(anyBoolean()))
                    .thenAnswer(__ -> publishedEntries - deletedEntries.size());
            doAnswer(__ -> {
                readPosition = LongStream.iterate(0, id -> id + 1).filter(id -> !deletedEntries.contains(id))
                        .findFirst().getAsLong();
                return null;
            }).when(cursor).rewind();
            // Only a read that waits for a new message can be cancelled.
            when(cursor.cancelPendingReadRequest()).thenAnswer(__ -> {
                boolean cancelled = pendingRead != null && readPosition >= publishedEntries;
                if (cancelled) {
                    pendingRead = null;
                }
                return cancelled;
            });
            doAnswer(invocation -> {
                assertThat(pendingRead).as("read that is already pending").isNull();
                pendingReadLimit = invocation.getArgument(0);
                pendingRead = invocation.getArgument(3);
                reads++;
                return null;
            }).when(cursor).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());
            doAnswer(invocation -> deletedEntries.add(invocation.getArgument(0, Position.class).getEntryId()))
                    .when(cursor).asyncDelete(any(Position.class), any(), any());
            doAnswer(invocation -> scheduledTasks.add(invocation.getArgument(0)))
                    .when(cursor).scheduleReadCallback(any(), anyLong(), any());
        }

        private void simulateProducer() {
            when(producer.closeAsync()).thenReturn(closeFuture);
            when(producer.isWritable()).thenReturn(true);
            doAnswer(invocation -> {
                SendCallback callback = invocation.getArgument(1);
                payloadsOfProducer++;
                if (failedSendHook != null) {
                    Runnable hook = failedSendHook;
                    failedSendHook = null;
                    hook.run();
                    callback.sendComplete(new PulsarClientException.AlreadyClosedException("closed"), null);
                } else {
                    sends.add(new Send(invocation.getArgument(0, MessageImpl.class).getSequenceId(), callback));
                }
                return null;
            }).when(producer).sendAsync(any(), any());
        }

        private PersistentReplicator replicator() {
            return (PersistentReplicator) replicator;
        }

        private void publish(int entries) {
            publishedEntries += entries;
        }

        /** Runs an action when the replicator starts to handle the entry, which is after it accepted the read. */
        private void beforeEntry(long entryId, Runnable action) {
            hookedEntry = entryId;
            entryHook = action;
        }

        private void failNextSend(Runnable beforeFailure) {
            failedSendHook = beforeFailure;
        }

        private void completeRead() {
            InFlightTask task = pendingRead;
            pendingRead = null;
            List<Entry> entries = new ArrayList<>();
            for (; readPosition < publishedEntries && entries.size() < pendingReadLimit; readPosition++) {
                if (deletedEntries.contains(readPosition)) {
                    continue;
                }
                Entry entry = entry(readPosition);
                int length = entry.getLength();
                when(entry.getLength()).thenAnswer(__ -> {
                    if (entry.getEntryId() == hookedEntry) {
                        hookedEntry = -1;
                        entryHook.run();
                    }
                    return length;
                });
                entries.add(entry);
            }
            readEntries.addAll(entries);
            replicator().readEntriesComplete(entries, task);
        }

        private void failRead() {
            InFlightTask task = pendingRead;
            pendingRead = null;
            replicator().readEntriesFailed(new ManagedLedgerException("read failed"), task);
        }

        private void acknowledgeSends() {
            List.copyOf(sends).stream().filter(send -> !deletedEntries.contains(send.entryId()))
                    .forEach(send -> send.callback().sendComplete(null, null));
        }

        private List<Long> sentEntries() {
            return sends.stream().map(Send::entryId).toList();
        }

        private void runScheduledTasks() {
            List<Runnable> tasks = List.copyOf(scheduledTasks);
            scheduledTasks.clear();
            tasks.forEach(Runnable::run);
        }

        private void restartAndAssertEverythingIsSentOnce(int entries) {
            for (int i = 0; i < 20 && sends.size() < entries; i++) {
                runScheduledTasks();
                if (pendingRead != null && readPosition < publishedEntries) {
                    completeRead();
                }
                acknowledgeSends();
            }
            assertThat(sentEntries()).as("sent entries").containsExactlyElementsOf(
                    LongStream.range(0, entries).boxed().toList());
            assertThat(replicator().getState()).as("state").isEqualTo(State.Started);
            assertThat(producerStarts).as("producer starts").isEqualTo(1);
            assertThat(replicator().getInflightMessagesCount())
                    .as("permits in use").isEqualTo(pendingRead == null ? 0 : pendingReadLimit);
            assertThat(replicator().waitForCursorRewindingRefCnf).as("rewinds in progress").isZero();
            assertEntriesReleased();
        }

        private void assertEntriesReleased() {
            int references = 0;
            for (Entry entry : readEntries) {
                verify(entry).release();
                ByteBuf buffer = entry.getDataBuffer();
                if (buffer.refCnt() > 0) {
                    references += buffer.refCnt();
                    buffer.release(buffer.refCnt());
                }
            }
            if (replicator instanceof TestShadowReplicator) {
                // ShadowReplicator leaks one reference for each sent entry, until the backport of #25732 is merged.
                assertThat(references).as("references to the entries").isIn(0, payloadsOfProducer);
            } else {
                // The simulated producer does not release the payloads that it got.
                assertThat(references).as("references to the entries").isEqualTo(payloadsOfProducer);
            }
        }
    }

    private interface TestReplicator {
        CompletableFuture<Void> startDisconnect();

        CompletableFuture<Void> startClosingProducer();
    }

    private static class TestGeoReplicator extends GeoPersistentReplicator implements TestReplicator {
        private TestGeoReplicator(PersistentTopic topic, ManagedCursor cursor, BrokerService brokerService,
                                  PulsarClientImpl replicationClient) throws PulsarServerException {
            super(topic, cursor, "local", "remote", brokerService, replicationClient);
        }

        @Override
        protected CompletableFuture<Void> prepareCreateProducer() {
            // Skip the preparation of the remote topic.
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> startDisconnect() {
            return disconnect();
        }

        @Override
        public CompletableFuture<Void> startClosingProducer() {
            return closeProducerAsync(true);
        }
    }

    private static class TestShadowReplicator extends ShadowReplicator implements TestReplicator {
        private TestShadowReplicator(PersistentTopic topic, ManagedCursor cursor, BrokerService brokerService,
                                     PulsarClientImpl replicationClient) throws PulsarServerException {
            super("persistent://public/default/shadow", topic, cursor, brokerService, replicationClient);
        }

        @Override
        public CompletableFuture<Void> startDisconnect() {
            return disconnect();
        }

        @Override
        public CompletableFuture<Void> startClosingProducer() {
            return closeProducerAsync(true);
        }
    }
}
