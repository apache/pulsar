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
import static org.mockito.Mockito.doAnswer;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.AbstractReplicator.State;
import org.apache.pulsar.broker.service.BrokerService;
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
            // On this branch the send callback resumes reads directly instead of through the executor, so the
            // permits are captured when the ACK deletes the entry, before the resumed read takes them again.
            AtomicInteger permitsAfterAck = new AtomicInteger(-1);
            doAnswer(invocation -> {
                permitsAfterAck.set(replicator.getPermitsIfNoPendingRead());
                return null;
            }).when(fixture.cursor).asyncDelete(any(Position.class), any(), any());
            callback.sendComplete(null, null);
            assertThat(permitsAfterAck.get()).isEqualTo(queueSize);

            verify(fixture.executor, never()).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
            verify(fixture.executor, never()).execute(any(Runnable.class));
            verify(fixture.cursor, times(2)).asyncReadEntriesOrWait(anyInt(), anyLong(), any(), any(), any());
        } finally {
            entry.releaseBuffer();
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

        return new ReplicatorFixture(topic, cursor, brokerService, replicationClient, executor);
    }

    private record ReadRequest(ReadEntriesCallback callback, Object context) {
    }

    private record EntryFixture(Entry entry, ByteBuf data) {
        private void releaseBuffer() {
            data.release(data.refCnt());
        }
    }

    private record ReplicatorFixture(PersistentTopic topic, ManagedCursor cursor, BrokerService brokerService,
                                     PulsarClientImpl replicationClient, EventLoopGroup executor) {
    }

    private static final class SchemaFailingGeoReplicator extends GeoPersistentReplicator {
        private final AtomicInteger schemaRequests = new AtomicInteger();
        private final boolean error;

        private SchemaFailingGeoReplicator(ReplicatorFixture fixture, boolean error) throws PulsarServerException {
            super(fixture.topic, fixture.cursor, "local", "remote", fixture.brokerService, fixture.replicationClient);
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
                    fixture.replicationClient);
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
}
