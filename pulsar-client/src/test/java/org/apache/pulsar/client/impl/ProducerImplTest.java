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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.DefaultEventLoop;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.ScheduledFuture;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerCryptoFailureAction;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.interceptor.ProducerInterceptor;
import org.apache.pulsar.client.impl.ProducerImpl.OpSendMsg;
import org.apache.pulsar.client.impl.ProducerImpl.OpSendMsgQueue;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.LatencyHistogram;
import org.apache.pulsar.client.impl.schema.AutoProduceBytesSchema;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ProducerImplTest {
    @DataProvider
    public Object[][] supersededResendAttempts() {
        return new Object[][] {{false, false}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "supersededResendAttempts", timeOut = 30000)
    public void testSupersededResendDoesNotCompleteProducerCreation(boolean startNewAttempt, boolean reuseConnection)
            throws Exception {
        try (ResendAttemptClient client = new ResendAttemptClient()) {
            ClientCnx firstCnx = client.newConnection();
            EmbeddedChannel firstChannel = (EmbeddedChannel) firstCnx.channel();
            client.nextConnection = firstCnx;
            CompletableFuture<Producer<byte[]>> created = new CompletableFuture<>();
            ProducerConfigurationData conf = new ProducerConfigurationData();
            conf.setBatchingEnabled(false);
            ProducerImpl<byte[]> producer = new ProducerImpl<>(client, "persistent://public/default/stale-resend",
                    conf, created, 0, Schema.BYTES, null, Optional.empty());
            try {
                BaseCommand firstCommand = readCommand(firstChannel, BaseCommand.Type.PRODUCER);
                long firstRequest = firstCommand.getProducer().getRequestId();
                receiveCommand(firstChannel, Commands.newProducerSuccess(firstRequest, "test-producer",
                        SchemaVersion.Empty));
                assertThat(created).as("resend is queued on the connection event loop").isNotDone();

                // The broker closes the producer before the queued resend runs. Go through the real close handler,
                // and drive the reconnect explicitly instead of waiting for the backoff timer.
                receiveCommand(firstChannel, Commands.newCloseProducer(firstCommand.getProducer().getProducerId(), -1));
                ClientCnx nextCnx = reuseConnection ? firstCnx : client.newConnection();
                client.nextConnection = nextCnx;
                long nextRequest = -1;
                if (startNewAttempt) {
                    producer.getConnectionHandler().grabCnx();
                    nextRequest = readCommand((EmbeddedChannel) nextCnx.channel(), BaseCommand.Type.PRODUCER)
                            .getProducer().getRequestId();
                }

                firstChannel.runPendingTasks();
                assertThat(producer.getState()).as("an old resend must not make an unregistered producer ready")
                        .isEqualTo(HandlerState.State.Connecting);
                assertThat(created).as("creation must wait for the current attempt's ProducerSuccess").isNotDone();

                if (!startNewAttempt) {
                    producer.getConnectionHandler().grabCnx();
                    nextRequest = readCommand((EmbeddedChannel) nextCnx.channel(), BaseCommand.Type.PRODUCER)
                            .getProducer().getRequestId();
                }
                receiveCommand((EmbeddedChannel) nextCnx.channel(), Commands.newProducerSuccess(nextRequest,
                        "test-producer", SchemaVersion.Empty));
                ((EmbeddedChannel) nextCnx.channel()).runPendingTasks();
                assertThat(created.get(5, TimeUnit.SECONDS)).isSameAs(producer);
                assertThat(producer.isConnected()).isTrue();
            } finally {
                // Closing the embedded transport also fails any pending close request, allowing normal cleanup.
                CompletableFuture<Void> closed = producer.closeAsync();
                client.closeChannels();
                closed.get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static void receiveCommand(EmbeddedChannel channel, ByteBuf frame) {
        // Match the frame decoder's output without writeInbound(), which would also drain the queued resend.
        channel.pipeline().fireChannelRead(frame.skipBytes(Integer.BYTES));
        channel.checkException();
    }

    private static BaseCommand readCommand(EmbeddedChannel channel, BaseCommand.Type expectedType) {
        ByteBuf frame = channel.readOutbound();
        assertThat(frame).isNotNull();
        BaseCommand command = parseCommand(frame);
        assertThat(command.getType()).isEqualTo(expectedType);
        return command;
    }

    /** Real client and protocol handlers with embedded transports so only the event-loop ordering is controlled. */
    private static class ResendAttemptClient extends PulsarClientImpl {
        private final List<EmbeddedChannel> channels = new ArrayList<>();
        private ClientCnx nextConnection;

        ResendAttemptClient() throws PulsarClientException {
            super(resendAttemptConfiguration());
        }

        private static ClientConfigurationData resendAttemptConfiguration() {
            ClientConfigurationData conf = new ClientConfigurationData();
            conf.setServiceUrl("pulsar://localhost:6650");
            conf.setNumIoThreads(1);
            conf.setNumListenerThreads(1);
            conf.setStatsIntervalSeconds(0);
            conf.setKeepAliveIntervalSeconds(0);
            conf.setInitialBackoffIntervalNanos(TimeUnit.HOURS.toNanos(1));
            conf.setMaxBackoffIntervalNanos(TimeUnit.HOURS.toNanos(1));
            return conf;
        }

        ClientCnx newConnection() {
            ClientCnx cnx = new ClientCnx(instrumentProvider(), getConfiguration(), eventLoopGroup());
            EmbeddedChannel channel = new EmbeddedChannel(cnx);
            channels.add(channel);
            readCommand(channel, BaseCommand.Type.CONNECT);
            receiveCommand(channel, Commands.newConnected(Commands.getCurrentProtocolVersion(), false, false));
            return cnx;
        }

        @Override
        public CompletableFuture<Pair<ClientCnx, Boolean>> getConnection(String topic,
                int randomKeyForSelectConnection) {
            return CompletableFuture.completedFuture(Pair.of(nextConnection, false));
        }

        void closeChannels() {
            channels.forEach(EmbeddedChannel::finishAndReleaseAll);
            channels.clear();
        }

        @Override
        public void close() throws PulsarClientException {
            try {
                closeChannels();
            } finally {
                super.close();
            }
        }
    }

    @DataProvider
    public Object[][] failedBatchBoundaries() {
        List<Object[]> cases = new ArrayList<>();
        for (BatcherBuilder builder : List.of(BatcherBuilder.DEFAULT, BatcherBuilder.KEY_BASED,
                new EntryBucketBatcherBuilder(List.of(0x4000, 0x8000, 0xC000)))) {
            for (String boundary : List.of("transaction-to-plain", "plain-to-transaction",
                    "different-transactions", "size", "duplicate")) {
                cases.add(new Object[] {builder, boundary});
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "failedBatchBoundaries")
    public void testFailedFlushPreservesBatchBoundary(BatcherBuilder builder, String boundary) {
        AtomicInteger failures = new AtomicInteger();
        // The real memory controller invokes this trigger when serialization grows the 1024-byte batch
        // buffer. Throw only once, after the reservation, so both recovery and accounting run normally.
        MemoryLimitController memory = new MemoryLimitController(0, 2100, () -> {
            if (failures.getAndIncrement() == 0) {
                throw new OutOfMemoryError("injected batch growth failure");
            }
        });
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatcherBuilder(builder);
        conf.setProducerName("batch-boundary-test");
        conf.setMaxPendingMessages(10);
        if (boundary.equals("size")) {
            conf.setBatchingMaxBytes(1005);
        }
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(HandlerState.State.Ready);
        MessageImpl<byte[]> first = newMessage(new byte[500]);
        MessageImpl<byte[]> second = newMessage(new byte[500]);
        MessageImpl<byte[]> incoming = newMessage(new byte[32]);
        for (MessageImpl<byte[]> message : List.of(first, second, incoming)) {
            message.getMessageBuilder().clearPublishTime();
            message.getMessageBuilder().setPartitionKey("key-1");
        }
        if (!boundary.equals("plain-to-transaction")) {
            first.getMessageBuilder().setTxnidMostBits(7L).setTxnidLeastBits(13L);
            second.getMessageBuilder().setTxnidMostBits(7L).setTxnidLeastBits(13L);
        }
        if (!boundary.equals("transaction-to-plain")) {
            incoming.getMessageBuilder().setTxnidMostBits(7L)
                    .setTxnidLeastBits(boundary.equals("different-transactions") ? 14L : 13L);
        }
        if (boundary.equals("duplicate")) {
            incoming.getMessageBuilder().setSequenceId(0L);
        }
        try {
            CompletableFuture<MessageId> firstSend = producer.internalSendAsync(first);
            CompletableFuture<MessageId> secondSend = producer.internalSendAsync(second);
            assertThat(failures).hasValue(0);
            CompletableFuture<MessageId> rejected = producer.internalSendAsync(incoming);
            assertThat(failures).as("the boundary flush failed while growing its payload").hasValue(1);
            assertThat(producer.pendingMessages).isEmpty();

            // Retry the retained batch through the real flush path and inspect its actual SEND metadata.
            producer.flushAsync();
            OpSendMsg op = producer.pendingMessages.peek();
            assertThat(op).isNotNull();
            assertThat(op.msgs).as("a failed flush must not admit the next batch's message")
                    .containsExactly(first, second);
            MessageMetadata metadata = metadataOf(op);
            assertThat(metadata.getNumMessagesInBatch()).isEqualTo(2);
            assertThat(metadata.hasTxnidMostBits()).isEqualTo(!boundary.equals("plain-to-transaction"));
            if (metadata.hasTxnidMostBits()) {
                assertThat(metadata.getTxnidLeastBits()).isEqualTo(13L);
            }
            assertThat(rejected).isCompletedExceptionally();
            assertThat(incoming.getDataBuffer().refCnt()).isZero();
            producer.ackReceived(null, op.sequenceId, op.highestSequenceId, 1L, 1L);
            assertThat(firstSend).isCompleted();
            assertThat(secondSend).isCompleted();
            assertThat(memory.currentUsage()).isZero();
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(10);

            CompletableFuture<MessageId> recovered = producer.newMessage().value(new byte[32]).sendAsync();
            producer.flushAsync();
            op = producer.pendingMessages.peek();
            assertThat(metadataOf(op).hasTxnidMostBits()).isFalse();
            producer.ackReceived(null, op.sequenceId, op.highestSequenceId, 1L, 2L);
            assertThat(recovered).isCompleted();
            assertThat(memory.currentUsage()).isZero();
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(10);
        } finally {
            producer.failPendingMessages(null, new PulsarClientException("test cleanup"));
        }
    }

    @DataProvider
    public Object[][] duplicateBatchBuilders() {
        return new Object[][] {
                {BatcherBuilder.DEFAULT},
                {BatcherBuilder.KEY_BASED},
                {new EntryBucketBatcherBuilder(List.of(0x4000, 0x8000, 0xC000))}
        };
    }

    @Test(dataProvider = "duplicateBatchBuilders")
    public void testFailedFlushKeepsDuplicateBatchSeparateFromLaterFreshMessage(BatcherBuilder builder) {
        AtomicInteger failures = new AtomicInteger();
        MemoryLimitController memory = new MemoryLimitController(0, 3000, () -> {
            if (failures.getAndIncrement() == 0) {
                throw new OutOfMemoryError("injected duplicate batch growth failure");
            }
        });
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatcherBuilder(builder);
        conf.setInitialSequenceId(0L);
        conf.setProducerName("duplicate-batch-boundary-test");
        conf.setMaxPendingMessages(10);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(HandlerState.State.Ready);
        MessageImpl<byte[]> duplicate = newMessage(new byte[1500]);
        MessageImpl<byte[]> incoming = newMessage(new byte[32]);
        MessageImpl<byte[]> later = newMessage(new byte[32]);
        long sequenceId = 0;
        for (MessageImpl<byte[]> message : List.of(duplicate, incoming, later)) {
            message.getMessageBuilder().clearPublishTime();
            message.getMessageBuilder().setPartitionKey("key-1").setSequenceId(sequenceId++);
        }
        try {
            CompletableFuture<MessageId> duplicateSend = producer.internalSendAsync(duplicate);
            assertThat(failures).hasValue(0);
            CompletableFuture<MessageId> rejected = producer.internalSendAsync(incoming);
            assertThat(failures).hasValue(1);
            assertThat(rejected).isCompletedExceptionally();
            assertThat(incoming.getDataBuffer().refCnt()).isZero();
            assertThat(producer.pendingMessages).isEmpty();

            // Send again before retrying the flush explicitly: rejecting sequence 1 must not let
            // sequence 2 join the retained duplicate batch, which the broker will discard as a whole.
            CompletableFuture<MessageId> laterSend = producer.internalSendAsync(later);
            producer.flushAsync();
            assertThat(producer.pendingMessages).hasSize(2);
            OpSendMsg duplicateOp = producer.pendingMessages.peek();
            assertThat(duplicateOp.msgs).containsExactly(duplicate);
            assertThat(metadataOf(duplicateOp).getSequenceId()).isZero();
            producer.ackReceived(null, duplicateOp.sequenceId, duplicateOp.highestSequenceId, 1L, 0L);
            OpSendMsg freshOp = producer.pendingMessages.peek();
            assertThat(freshOp.msgs).containsExactly(later);
            assertThat(metadataOf(freshOp).getSequenceId()).isEqualTo(2L);
            producer.ackReceived(null, freshOp.sequenceId, freshOp.highestSequenceId, 1L, 1L);
            assertThat(duplicateSend).isCompleted();
            assertThat(laterSend).isCompleted();
            assertThat(producer.pendingMessages).isEmpty();
            assertThat(memory.currentUsage()).isZero();
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(10);
        } finally {
            producer.failPendingMessages(null, new PulsarClientException("test cleanup"));
        }
    }

    @DataProvider
    public Object[][] multiBatchBuilders() {
        return new Object[][] {
                {BatcherBuilder.KEY_BASED, false},
                {BatcherBuilder.KEY_BASED, true},
                {new EntryBucketBatcherBuilder(List.of(0x4000, 0x8000, 0xC000)), false},
                {new EntryBucketBatcherBuilder(List.of(0x4000, 0x8000, 0xC000)), true}
        };
    }

    @Test(dataProvider = "multiBatchBuilders")
    public void testFailedFirstAddDoesNotBlockAnotherBucket(BatcherBuilder builder, boolean retainAnotherBucket) {
        AtomicInteger failures = new AtomicInteger();
        MemoryLimitController memory = new MemoryLimitController(0, retainAnotherBucket ? 2000 : 1000, () -> {
            if (failures.getAndIncrement() == 0) {
                throw new OutOfMemoryError("injected first batch allocation failure");
            }
        });
        BatchMessageContainerBase container = (BatchMessageContainerBase) builder.build();
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatcherBuilder(() -> container);
        conf.setProducerName("failed-add-test");
        conf.setMaxPendingMessages(10);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(HandlerState.State.Ready);
        try {
            CompletableFuture<MessageId> existing = retainAnotherBucket
                    ? producer.newMessage().key("key-2").value(new byte[16]).sendAsync() : null;
            CompletableFuture<MessageId> failed = producer.newMessage().key("key-1").value(new byte[16])
                    .sendAsync();
            assertThat(failed).isCompletedExceptionally();
            assertThat(container.getNumMessagesInBatch()).isEqualTo(retainAnotherBucket ? 1 : 0);
            assertThat(memory.currentUsage()).isEqualTo(retainAnotherBucket ? 1040L : 0L);
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(retainAnotherBucket ? 9 : 10);
            boolean emptyAfterFailure = container.isEmpty();

            // key-1 and key-2 belong to different entry buckets as well as different key-based batches.
            CompletableFuture<MessageId> recovered = producer.newMessage().key("key-2").value(new byte[16])
                    .sendAsync();
            producer.flushAsync();
            assertThat(producer.pendingMessages.size())
                    .as("the empty failed bucket must not block another bucket's flush").isEqualTo(1);
            OpSendMsg op = producer.pendingMessages.peek();
            assertThat(op.msgs).allSatisfy(message -> assertThat(message.getKey()).isEqualTo("key-2"));
            producer.ackReceived(null, op.sequenceId, op.highestSequenceId, 1L, 1L);
            assertThat(recovered).isCompleted();
            if (existing != null) {
                assertThat(existing).isCompleted();
            }
            assertThat(emptyAfterFailure).as("only non-empty buckets should remain after a failed add")
                    .isEqualTo(!retainAnotherBucket);
            assertThat(container.isEmpty()).isTrue();
            assertThat(memory.currentUsage()).isZero();
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(10);
        } finally {
            producer.failPendingMessages(null, new PulsarClientException("test cleanup"));
        }
    }

    private static MessageMetadata metadataOf(OpSendMsg op) {
        ByteBuf header = op.cmd.getFirst().duplicate();
        int commandSize = header.getInt(header.readerIndex() + 4);
        header.skipBytes(8 + commandSize);
        return Commands.parseMessageMetadata(header);
    }

    @DataProvider
    public Object[][] completionErrors() {
        return new Object[][] {{null}, {new PulsarClientException.TimeoutException("send timed out", 41)}};
    }

    @Test(dataProvider = "completionErrors")
    public void testCustomCompletionStatsSurviveOperationRecycle(Exception error) {
        MessageImpl<byte[]> message = MessageImpl.create(new MessageMetadata(),
                ByteBuffer.wrap(new byte[128]), Schema.BYTES, "test-topic");
        SendCallback callback = mock(SendCallback.class);
        ProducerImpl.OpSendMsg operation = ProducerImpl.OpSendMsg.create(
                LatencyHistogram.NOOP, message, null, 41, callback);
        OpSendMsgStats snapshot;
        Throwable completionError;
        try {
            operation.updateSentTimestamp();
            operation.retryCount = 2;
            operation.batchSizeByte = 1024;
            operation.numMessagesInBatch = 5;
            operation.highestSequenceId = 45;
            operation.totalChunks = 2;
            operation.chunkId = 1;
            operation.sendComplete(error);
            ArgumentCaptor<OpSendMsgStats> statsCaptor = ArgumentCaptor.forClass(OpSendMsgStats.class);
            ArgumentCaptor<Throwable> errorCaptor = ArgumentCaptor.forClass(Throwable.class);
            verify(callback).sendComplete(errorCaptor.capture(), statsCaptor.capture());
            snapshot = statsCaptor.getValue();
            completionError = errorCaptor.getValue();
        } finally {
            operation.recycle();
            message.getDataBuffer().release();
            message.recycle();
        }
        assertEquals(snapshot.getUncompressedSize(), 128L);
        assertEquals(snapshot.getSequenceId(), 41L);
        assertEquals(snapshot.getRetryCount(), 2);
        assertEquals(snapshot.getBatchSizeByte(), 1024L);
        assertEquals(snapshot.getNumMessagesInBatch(), 5);
        assertEquals(snapshot.getHighestSequenceId(), 45L);
        assertEquals(snapshot.getTotalChunks(), 2);
        assertEquals(snapshot.getChunkId(), 1);
        if (error == null) {
            assertNull(completionError);
        } else {
            assertTrue(completionError instanceof PulsarClientException.TimeoutException);
            assertEquals(((PulsarClientException.TimeoutException) completionError).getSequenceId(), 41L);
            assertTrue(completionError.getMessage().contains("retryCount 2"));
        }
    }

    @Test
    public void testChunkedMessageCtxDeallocate() {
        int totalChunks = 3;
        ProducerImpl.ChunkedMessageCtx ctx = ProducerImpl.ChunkedMessageCtx.get(totalChunks);
        MessageIdImpl testMessageId = new MessageIdImpl(1, 1, 1);
        ctx.firstChunkMessageId = testMessageId;

        for (int i = 0; i < totalChunks; i++) {
            ProducerImpl.OpSendMsg opSendMsg =
                    ProducerImpl.OpSendMsg.create(
                            LatencyHistogram.NOOP,
                            MessageImpl.create(new MessageMetadata(), ByteBuffer.allocate(0), Schema.STRING, null),
                            null, 0, null);
            opSendMsg.chunkedMessageCtx = ctx;
            // check the ctx hasn't been deallocated.
            assertEquals(ctx.firstChunkMessageId, testMessageId);
            opSendMsg.recycle();
        }

        // check if the ctx is deallocated successfully.
        assertNull(ctx.firstChunkMessageId);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPopulateMessageSchema() {
        MessageImpl<?> msg = mock(MessageImpl.class);
        when(msg.hasReplicateFrom()).thenReturn(true);
        doReturn(mock(Schema.class)).when(msg).getSchemaInternal();
        when(msg.getSchemaInfoForReplicator()).thenReturn(null);
        ProducerImpl<?> producer = mock(ProducerImpl.class, withSettings()
                .defaultAnswer(Mockito.CALLS_REAL_METHODS));
        assertTrue(producer.populateMessageSchema(msg, null));
        verify(msg).setSchemaState(MessageImpl.SchemaState.Ready);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFailPendingMessagesSyncRetry()
            throws Exception {
        ProducerImpl<byte[]> producer =
                Mockito.mock(ProducerImpl.class, Mockito.CALLS_REAL_METHODS);
        // Disable batching
        Mockito.doReturn(false)
                .when(producer)
                .isBatchMessagingEnabled();

        // Stub semaphore release (not under test)
        Mockito.doNothing()
                .when(producer)
                .semaphoreRelease(Mockito.anyInt());

        // Stub client cleanup path (not under test)
        PulsarClientImpl client = Mockito.mock(PulsarClientImpl.class);
        Mockito.when(client.getMemoryLimitController())
                .thenReturn(Mockito.mock(MemoryLimitController.class));
        FieldUtils.writeField(producer, "client", client, true);

        // Real pending queue
        ProducerImpl.OpSendMsgQueue pendingQueue = new ProducerImpl.OpSendMsgQueue();
        FieldUtils.writeField(producer, "pendingMessages", pendingQueue, true);

        // OpSendMsg that retries reentrantly
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        ProducerImpl.OpSendMsg op = ProducerImpl.OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class),
                msg,
                Mockito.mock(ByteBufPair.class),
                1L,
                Mockito.mock(SendCallback.class)
        );
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;

        MessageImpl<?> retryMsg = Mockito.mock(MessageImpl.class);
        Mockito.when(retryMsg.getUncompressedSize()).thenReturn(10);

        // Override sendComplete to Reentrant retry via spy
        ProducerImpl.OpSendMsg firstSpy = Mockito.spy(op);
        Mockito.doAnswer(invocation -> {
            // Reentrant retry during callback
            ProducerImpl.OpSendMsg retryOp = ProducerImpl.OpSendMsg.create(
                    Mockito.mock(LatencyHistogram.class),
                    retryMsg,
                    Mockito.mock(ByteBufPair.class),
                    2L,
                    Mockito.mock(SendCallback.class)
            );
            retryOp.totalChunks = 1;
            retryOp.chunkId = 0;
            retryOp.numMessagesInBatch = 1;
            pendingQueue.add(retryOp);
            return null;
        }).when(firstSpy).sendComplete(Mockito.any());
        Mockito.doNothing()
                .when(firstSpy)
                .recycle();

        // Seed initial pending message
        pendingQueue.add(firstSpy);

        // Invoke failPendingMessages(null, ex)
        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timeout"));
        assertEquals(producer.getPendingQueueSize(), 1,
                "Retry Op should exist in the pending Queue");
        assertEquals(pendingQueue.peek().sequenceId, 2L,
                "Retry Op SequenceId should match with the one in pendingQueue");
    }

    /**
     * The send timeout fails the queued messages through {@link ProducerImpl#failPendingMessages}. Each message must
     * give back its permit and memory before its send completes: a caller woken by the failed send, or a retry from
     * its callback, must not find them still held by the thread that is failing the queue.
     */
    @Test
    public void testFailPendingMessagesReleasesAccountingBeforeCompletingSends() {
        MemoryLimitController memory = new MemoryLimitController(1024 * 1024);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setProducerName("fail-pending-accounting-test");
        conf.setBatchingEnabled(false);
        conf.setMaxPendingMessages(10);
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        // Not connected, as once the broker went away: the messages wait in the pending queue until they time out.
        producer.setState(HandlerState.State.Connecting);

        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        List<Long> memoryAtCompletion = new ArrayList<>();
        List<Integer> permitsAtCompletion = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            CompletableFuture<MessageId> send = producer.newMessage().value(new byte[10]).sendAsync();
            // Runs on the failing thread as the send completes, which is when a caller blocked in send() wakes up.
            send.whenComplete((messageId, e) -> {
                memoryAtCompletion.add(memory.currentUsage());
                permitsAtCompletion.add(producer.availableSendPermitsForTesting());
            });
            sends.add(send);
        }
        assertThat(producer.getPendingQueueSize()).isEqualTo(2);
        assertThat(memory.currentUsage()).isEqualTo(20);
        assertThat(producer.availableSendPermitsForTesting()).isEqualTo(8);

        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("send timed out"));

        assertThat(sends).allSatisfy(send -> assertThat(send).failsWithin(Duration.ZERO)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.TimeoutException.class));
        // Each send sees its own message's accounting released, and the next message's still held.
        assertThat(memoryAtCompletion).containsExactly(10L, 0L);
        assertThat(permitsAtCompletion).containsExactly(9, 10);
    }

    /**
     * When the producer is in a terminal state, {@link ProducerImpl#processOpSendMsg} fails the message right away.
     * The memory reserved for that message must be given back to the {@link MemoryLimitController} exactly once:
     * releasing it twice makes {@code currentUsage} drift below zero and permanently disables the client memory
     * limit.
     */
    @Test
    public void testProcessOpSendMsgInTerminalStateReleasesMemoryOnce() throws Exception {
        for (ProducerImpl.State state : new ProducerImpl.State[] {
                ProducerImpl.State.Terminated, ProducerImpl.State.Closed, ProducerImpl.State.ProducerFenced}) {
            @SuppressWarnings("unchecked")
            ProducerImpl<byte[]> producer = Mockito.mock(ProducerImpl.class, Mockito.CALLS_REAL_METHODS);
            // Disable batching, so that releaseSemaphoreForSendOp() releases a single permit
            Mockito.doReturn(false).when(producer).isBatchMessagingEnabled();
            // The semaphore is not under test
            Mockito.doNothing().when(producer).semaphoreRelease(Mockito.anyInt());

            MemoryLimitController memoryLimitController = new MemoryLimitController(1024 * 1024);
            PulsarClientImpl client = Mockito.mock(PulsarClientImpl.class);
            Mockito.when(client.getMemoryLimitController()).thenReturn(memoryLimitController);
            FieldUtils.writeField(producer, "client", client, true);

            int uncompressedSize = 128;
            MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
            Mockito.when(msg.getUncompressedSize()).thenReturn(uncompressedSize);
            // Build the op through the batch factory so that op.msg is null and the message size check is skipped
            ProducerImpl.OpSendMsg op = ProducerImpl.OpSendMsg.create(
                    Mockito.mock(LatencyHistogram.class),
                    Collections.<MessageImpl<?>>singletonList(msg),
                    Mockito.mock(ByteBufPair.class),
                    1L,
                    Mockito.mock(SendCallback.class),
                    0);

            memoryLimitController.forceReserveMemory(op.uncompressedSize);
            assertEquals(memoryLimitController.currentUsage(), uncompressedSize);

            producer.setState(state);
            producer.processOpSendMsg(op);

            assertEquals(memoryLimitController.currentUsage(), 0,
                    "The memory reserved for the message must be released exactly once in state " + state);
        }
    }

    @DataProvider
    public Object[][] terminalStatesReachedBeforeBatching() {
        return new Object[][] {
                {HandlerState.State.Closed, PulsarClientException.AlreadyClosedException.class},
                {HandlerState.State.Terminated, PulsarClientException.TopicTerminatedException.class},
                {HandlerState.State.ProducerFenced, PulsarClientException.ProducerFencedException.class},
        };
    }

    /**
     * A send checks the producer state before it takes the producer lock to add its message to the batch. If the
     * producer reaches a terminal state in between, it has failed the messages it held and no longer schedules batch
     * flushes: the message must fail, or its send never completes. A scalable topic producer closes the producer of a
     * segment that a split or merge sealed while its own sends may still be on their way to it.
     */
    @Test(dataProvider = "terminalStatesReachedBeforeBatching", timeOut = 30000)
    public void testBatchedSendFailsWhenProducerEndsBeforeItIsBatched(HandlerState.State terminalState,
            Class<? extends PulsarClientException> expectedFailure) throws Exception {
        MemoryLimitController memory = new MemoryLimitController(1024 * 1024);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getConnection(anyString(), anyInt())).thenReturn(new CompletableFuture<>());
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setProducerName("batched-send-test");
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        assertTrue(producer.isBatchMessagingEnabled());
        // Not connected, as once the broker closed the producer: a message waits for the connection, and a close
        // fails the waiting messages right away.
        producer.setState(HandlerState.State.Connecting);

        AtomicReference<CompletableFuture<MessageId>> send = new AtomicReference<>();
        Thread sender = new Thread(() -> send.set(producer.newMessage().value(new byte[10]).sendAsync()));
        synchronized (producer) {
            sender.start();
            // The sender has checked the state, and waits for the lock to add its message to the batch.
            Awaitility.await().until(() -> {
                StackTraceElement[] stack = sender.getStackTrace();
                return sender.getState() == Thread.State.BLOCKED && stack.length > 0
                        && stack[0].getMethodName().equals("sendAsync");
            });
            if (terminalState == HandlerState.State.Closed) {
                producer.closeAsync().get(5, TimeUnit.SECONDS);
            } else {
                producer.setState(terminalState);
            }
        }
        sender.join();

        assertThat(send.get()).failsWithin(Duration.ofSeconds(5))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(expectedFailure);
        assertThat(memory.currentUsage()).as("memory reserved for the message").isZero();
    }

    @Test
    public void testConnectionOpenedAfterProducerCloseReleasesConnection() {
        PulsarClientImpl client = mockedPulsarClient();
        CompletableFuture<Pair<ClientCnx, Boolean>> connectionFuture = new CompletableFuture<>();
        when(client.getConnection(Mockito.anyString(), Mockito.anyInt())).thenReturn(connectionFuture);
        ProducerImpl<byte[]> producer = constructProducer(client, new ProducerConfigurationData());
        ClientCnx clientCnx = mock(ClientCnx.class, Mockito.RETURNS_DEEP_STUBS);

        producer.setState(ProducerImpl.State.Closed);
        producer.connectionOpened(clientCnx).join();

        verify(client.getCnxPool()).releaseConnection(clientCnx);
        connectionFuture.completeExceptionally(new PulsarClientException("producer closed during connect"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAutoProduceBytesWithoutSchemaUsesFeatureFlag() throws IllegalAccessException {
        PulsarClientImpl client = mockedPulsarClient();
        FieldUtils.writeField(client, "conf", client.getConfiguration(), true);
        AutoProduceBytesSchema autoSchema = (AutoProduceBytesSchema) Schema.AUTO_PRODUCE_BYTES();
        autoSchema.setSchema(Schema.STRING);
        ProducerImpl<byte[]> producer = constructProducer(client, new ProducerConfigurationData(), autoSchema, null);
        ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.isSupportsAutoProduceBytesWithoutSchema()).thenReturn(true);
        AtomicReference<BaseCommand> command = new AtomicReference<>();
        doAnswer(invocation -> {
            command.set(parseCommand(invocation.getArgument(0)));
            return new CompletableFuture<ProducerResponse>();
        }).when(cnx).sendRequestWithId(any(), anyLong());

        producer.connectionOpened(cnx);

        assertTrue(command.get().getProducer().isAutoProduceBytes());
        assertFalse(command.get().getProducer().hasSchema());
        verify(client, never()).reloadSchemaForAutoProduceProducer(anyString(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAutoProduceBytesWithOldBrokerRegistersSchema() throws IllegalAccessException {
        PulsarClientImpl client = mockedPulsarClient();
        FieldUtils.writeField(client, "conf", client.getConfiguration(), true);
        AutoProduceBytesSchema autoSchema = (AutoProduceBytesSchema) Schema.AUTO_PRODUCE_BYTES();
        autoSchema.setSchema(Schema.STRING);
        ProducerImpl<byte[]> producer = constructProducer(client, new ProducerConfigurationData(), autoSchema, null);
        ClientCnx cnx = mock(ClientCnx.class);
        AtomicReference<BaseCommand> command = new AtomicReference<>();
        doAnswer(invocation -> {
            command.set(parseCommand(invocation.getArgument(0)));
            return new CompletableFuture<ProducerResponse>();
        }).when(cnx).sendRequestWithId(any(), anyLong());
        producer.connectionOpened(cnx);

        assertTrue(command.get().getProducer().isAutoProduceBytes());
        assertTrue(command.get().getProducer().hasSchema());
        verify(client, never()).reloadSchemaForAutoProduceProducer(anyString(), any());
    }

    @Test
    public void testCloseNotConnectedProducerClosesInterceptorsOnce() throws Exception {
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getConnection(Mockito.anyString(), Mockito.anyInt())).thenReturn(new CompletableFuture<>());
        ProducerInterceptor interceptor = mock(ProducerInterceptor.class);
        ProducerImpl<byte[]> producer = constructProducer(client, new ProducerConfigurationData(),
                new ProducerInterceptors(Collections.singletonList(interceptor)));

        producer.closeAsync().get(5, TimeUnit.SECONDS);
        producer.closeAsync().get(5, TimeUnit.SECONDS);

        verify(interceptor).close();
    }

    private static ProducerConfigurationData encryptedProducerConf() {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setEncryptionKeys(new TreeSet<>(Collections.singleton("key")));
        conf.setCryptoKeyReader(mock(CryptoKeyReader.class));
        return conf;
    }

    @DataProvider
    public Object[][] keyTaskTiming() {
        return new Object[][]{{true}, {false}};
    }

    /**
     * A key that cannot be loaded fails the creation, and the producer is closed and taken out of the client with
     * its key task cancelled, whether the task runs while the constructor is still scheduling it ({@code inline})
     * or later.
     */
    @Test(dataProvider = "keyTaskTiming")
    @SuppressWarnings("unchecked")
    public void testKeyThatCannotBeLoadedClosesTheProducer(boolean inline) {
        PulsarClientImpl client = mockedPulsarClient();
        EventLoopGroup eventLoopGroup = client.eventLoopGroup();
        ScheduledFuture<?> keyTask = mock(ScheduledFuture.class);
        AtomicReference<Runnable> scheduled = new AtomicReference<>();
        doAnswer(invocation -> {
            Runnable task = invocation.getArgument(0);
            if (inline) {
                task.run();
            } else {
                scheduled.set(task);
            }
            return keyTask;
        }).when(eventLoopGroup).scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any());
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setEncryptionKeys(new TreeSet<>(Collections.singleton("missing-key")));
        conf.setCryptoKeyReader(mock(CryptoKeyReader.class)); // returns no key
        CompletableFuture<Producer<byte[]>> created = new CompletableFuture<>();

        ProducerImpl<byte[]> producer = new ProducerImpl<>(client, "persistent://public/default/key-failure", conf,
                created, 0, Schema.BYTES, null, Optional.empty());
        if (!inline) {
            scheduled.get().run();
        }

        assertTrue(created.isCompletedExceptionally(), "The creation must fail");
        assertThatThrownBy(created::join).hasCauseInstanceOf(PulsarClientException.CryptoException.class);
        assertEquals(producer.getState(), HandlerState.State.Closed);
        verify(keyTask).cancel(false);
        verify(client).cleanupProducer(producer);
    }

    @DataProvider
    public Object[][] firstKeyLoad() {
        return new Object[][]{
                {null},
                {new PulsarClientException.CryptoException("no key")},
                {new IllegalStateException("key reader broken")},
        };
    }

    /** A producer that encrypts, whose key task is captured instead of run, connected through a mocked cnx. */
    private static final class ProducerWaitingForItsKey implements AutoCloseable {
        final PulsarClientImpl client = mockedPulsarClient();
        final AtomicReference<Runnable> keyTask = new AtomicReference<>();
        final ScheduledFuture<?> keyTaskFuture = mock(ScheduledFuture.class);
        @SuppressWarnings("unchecked")
        final MessageCrypto<MessageMetadata, MessageMetadata> crypto = mock(MessageCrypto.class);
        final List<TimerTask> timerTasks = new ArrayList<>();
        final List<Timeout> timeouts = new ArrayList<>();
        final CompletableFuture<Producer<byte[]>> created = new CompletableFuture<>();
        final DefaultEventLoop eventLoop = new DefaultEventLoop();
        final ClientCnx cnx = mock(ClientCnx.class, Mockito.RETURNS_DEEP_STUBS);
        final ProducerImpl<byte[]> producer;

        @SuppressWarnings("unchecked")
        ProducerWaitingForItsKey(Exception keyLoadFailure) throws Exception {
            EventLoopGroup eventLoopGroup = client.eventLoopGroup();
            doAnswer(invocation -> {
                keyTask.set(invocation.getArgument(0));
                return keyTaskFuture;
            }).when(eventLoopGroup).scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any());
            when(client.getConnection(anyString(), anyInt())).thenReturn(new CompletableFuture<>());
            if (keyLoadFailure != null) {
                doThrow(keyLoadFailure).when(crypto).addPublicKeyCipher(any(), any());
            }
            ProducerConfigurationData conf = encryptedProducerConf();
            conf.setMessageCrypto(crypto);
            producer = new ProducerImpl<>(client, "persistent://public/default/slow-key", conf, created, 0,
                    Schema.BYTES, null, Optional.empty());
            Timer timer = client.timer();
            doAnswer(invocation -> {
                timerTasks.add(invocation.getArgument(0));
                Timeout timeout = mock(Timeout.class);
                timeouts.add(timeout);
                return timeout;
            }).when(timer).newTimeout(any(), anyLong(), any());

            when(cnx.ctx().channel().eventLoop()).thenReturn(eventLoop);
            ProducerResponse response = mock(ProducerResponse.class);
            when(response.getProducerName()).thenReturn("slow-key-producer");
            doAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                return CompletableFuture.completedFuture(response);
            }).when(cnx).sendRequestWithId(any(ByteBuf.class), anyLong());
        }

        /** Opens the connection and waits for the producer to be ready on it. */
        void connect() throws Exception {
            producer.connectionOpened(cnx).get(10, TimeUnit.SECONDS);
            eventLoop.submit(() -> { }).get(10, TimeUnit.SECONDS);
            assertEquals(producer.getState(), HandlerState.State.Ready);
        }

        @Override
        public void close() throws Exception {
            try {
                producer.closeAsync().get(10, TimeUnit.SECONDS);
            } finally {
                eventLoop.shutdownGracefully(0, 10, TimeUnit.SECONDS).sync();
            }
        }
    }

    /**
     * The key task runs apart from the connection. When the connection is ready before the first key load has
     * finished, the creation must wait for it: it completes once the key is loaded and fails if the load does,
     * with a crypto error or with any other exception the key reader throws.
     */
    @Test(dataProvider = "firstKeyLoad")
    public void testCreationWaitsForTheFirstKeyLoad(Exception keyLoadFailure) throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(keyLoadFailure)) {
            waiting.connect();
            assertFalse(waiting.created.isDone(), "The creation must wait for the first key load");

            waiting.keyTask.get().run();

            if (keyLoadFailure == null) {
                assertSame(waiting.created.get(10, TimeUnit.SECONDS), waiting.producer);
                assertEquals(waiting.producer.getState(), HandlerState.State.Ready);
            } else {
                assertTrue(waiting.created.isCompletedExceptionally(), "The creation must fail without the key");
                assertThatThrownBy(waiting.created::join).hasCauseInstanceOf(PulsarClientException.class);
                assertEquals(waiting.producer.getState(), HandlerState.State.Closed);
                verify(waiting.client).cleanupProducer(waiting.producer);
            }
        }
    }

    /**
     * A connection lost while the creation waits for the key is not a failure: the producer reconnects, and the
     * creation completes once it is ready again with the key loaded.
     */
    @Test
    public void testCreationWaitsThroughAReconnectForTheFirstKeyLoad() throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            waiting.connect();
            waiting.producer.connectionClosed(waiting.cnx, Optional.empty(), Optional.empty());
            assertEquals(waiting.producer.getState(), HandlerState.State.Connecting);

            waiting.keyTask.get().run();
            assertFalse(waiting.created.isDone(), "A reconnecting producer is not created yet");
            assertFalse(waiting.producer.isTerminalState());

            waiting.connect();
            assertSame(waiting.created.get(10, TimeUnit.SECONDS), waiting.producer);
        }
    }

    /** A producer closed while its creation waits for the key fails the creation instead of leaving it pending. */
    @Test
    public void testCreationFailsWhenTheProducerIsClosedBeforeTheFirstKeyLoad() throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            waiting.connect();

            waiting.producer.closeAsync().get(10, TimeUnit.SECONDS);

            assertTrue(waiting.created.isCompletedExceptionally(), "The creation must not stay pending");
            assertThatThrownBy(waiting.created::join)
                    .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
        }
    }

    /**
     * The key can load while the producer is reconnecting, so the creation waits for the next connection. A close
     * before that connection must fail the creation too: nothing else would complete it anymore.
     */
    @Test
    public void testCreationFailsWhenTheProducerIsClosedWhileReconnectingAfterTheKeyLoaded() throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            waiting.connect();
            waiting.producer.connectionClosed(waiting.cnx, Optional.empty(), Optional.empty());
            waiting.keyTask.get().run();
            assertFalse(waiting.created.isDone(), "A reconnecting producer is not created yet");

            waiting.producer.closeAsync().get(10, TimeUnit.SECONDS);

            assertTrue(waiting.created.isCompletedExceptionally(), "The creation must not stay pending");
            assertThatThrownBy(waiting.created::join)
                    .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
        }
    }

    /**
     * A key reader can fail with an error rather than an exception, for instance when a class it depends on is
     * missing. The creation must fail with it too instead of waiting for a key load that has ended.
     */
    @Test
    public void testCreationFailsWhenTheFirstKeyLoadFailsWithAnError() throws Exception {
        NoClassDefFoundError keyReaderError = new NoClassDefFoundError("com/example/kms/Client");
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            doThrow(keyReaderError).when(waiting.crypto).addPublicKeyCipher(any(), any());
            waiting.connect();

            waiting.keyTask.get().run();

            assertTrue(waiting.created.isCompletedExceptionally(), "The creation must not wait for an ended key load");
            assertThatThrownBy(waiting.created::join).hasRootCause(keyReaderError);
            assertEquals(waiting.producer.getState(), HandlerState.State.Closed);
            verify(waiting.client).cleanupProducer(waiting.producer);
        }
    }

    @DataProvider
    public Object[][] keyRefreshFailures() {
        return new Object[][] {{new PulsarClientException.CryptoException("injected")},
                {new IllegalStateException("injected")}, {new NoClassDefFoundError("injected")}};
    }

    /** A later refresh of the data key that fails is logged for each kind of failure, and the producer goes on. */
    @Test(dataProvider = "keyRefreshFailures")
    public void testLaterKeyRefreshFailureIsLogged(Throwable failure) throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null);
             ProducerLogCapture logs = new ProducerLogCapture()) {
            waiting.connect();
            waiting.keyTask.get().run();
            assertSame(waiting.created.get(10, TimeUnit.SECONDS), waiting.producer);

            doThrow(failure).when(waiting.crypto).addPublicKeyCipher(any(), any());
            waiting.keyTask.get().run();

            assertThat(logs.messages()).filteredOn(message -> message.contains("Failed to refresh the data key"))
                    .hasSize(1);
            assertEquals(waiting.producer.getState(), HandlerState.State.Ready);
            verify(waiting.keyTaskFuture, never()).cancel(anyBoolean());
        }
    }

    /** A key reader that fails after the creation has timed out must not announce another attempt. */
    @Test(dataProvider = "keyRefreshFailures")
    public void testNoRefreshIsAnnouncedAfterAFailedCreation(Throwable failure) throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null);
             ProducerLogCapture logs = new ProducerLogCapture()) {
            waiting.connect();
            waiting.timerTasks.get(0).run(waiting.timeouts.get(0));
            doThrow(failure).when(waiting.crypto).addPublicKeyCipher(any(), any());
            waiting.keyTask.get().run();

            assertThat(logs.messages()).noneMatch(message -> message.contains("Failed to refresh the data key"))
                    .anyMatch(message -> message.contains("The producer is closed"));
        }
    }

    /** Collects what the producer logs with the level warn and above. */
    private static class ProducerLogCapture implements AutoCloseable {
        private final LoggerContext context = (LoggerContext) LogManager.getContext(false);
        private final LoggerConfig loggerConfig =
                context.getConfiguration().getLoggerConfig(ProducerImpl.class.getName());
        private final List<String> messages = new CopyOnWriteArrayList<>();
        private final AbstractAppender appender = new AbstractAppender(
                "ProducerLogCapture", null, PatternLayout.createDefaultLayout(), false, null) {
            @Override
            public void append(LogEvent event) {
                if (ProducerImpl.class.getName().equals(event.getLoggerName())) {
                    messages.add(event.getMessage().getFormattedMessage());
                }
            }
        };

        ProducerLogCapture() {
            appender.start();
            loggerConfig.addAppender(appender, Level.WARN, null);
            context.updateLoggers();
        }

        List<String> messages() {
            return messages;
        }

        @Override
        public void close() {
            loggerConfig.removeAppender(appender.getName());
            context.updateLoggers();
            appender.stop();
        }
    }

    @DataProvider
    public Object[][] keyLoadAndReconnectOrderings() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    /**
     * An unrecoverable error on the connection fails the creation with that error, whether the key has loaded and
     * whether the producer was ready once before: the close that follows must not replace it with its own.
     */
    @Test(dataProvider = "keyLoadAndReconnectOrderings")
    public void testCreationFailsWithTheUnrecoverableError(boolean keyLoaded, boolean reconnect) throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            if (reconnect) {
                waiting.connect();
                waiting.producer.connectionClosed(waiting.cnx, Optional.empty(), Optional.empty());
            }
            if (keyLoaded) {
                waiting.keyTask.get().run();
            }
            assertThat(waiting.created).isNotDone();
            PulsarClientException error = new PulsarClientException.TopicDoesNotExistException("topic deleted");
            doAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                return FutureUtil.failedFuture(error);
            }).when(waiting.cnx).sendRequestWithId(any(ByteBuf.class), anyLong());

            waiting.producer.connectionOpened(waiting.cnx).get(10, TimeUnit.SECONDS);

            assertThatThrownBy(waiting.created::join).hasCause(error);
            assertThat(waiting.producer.getState()).isEqualTo(HandlerState.State.Closed);
            verify(waiting.keyTaskFuture).cancel(false);
            verify(waiting.client).cleanupProducer(waiting.producer);
        }
    }

    /** A key that does not load before the producer deadline fails the creation and closes the producer. */
    @Test
    public void testCreationFailsWhenTheFirstKeyLoadTimesOut() throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            waiting.connect();
            assertThat(waiting.timerTasks).hasSize(1);

            waiting.timerTasks.get(0).run(waiting.timeouts.get(0));

            assertThatThrownBy(waiting.created::join)
                    .hasCauseInstanceOf(PulsarClientException.TimeoutException.class);
            assertThat(waiting.producer.getState()).isEqualTo(HandlerState.State.Closed);
            verify(waiting.keyTaskFuture).cancel(false);
            verify(waiting.client).cleanupProducer(waiting.producer);
            // A key reader already running when the task was cancelled can still return: it must not revive it.
            waiting.keyTask.get().run();
            assertThatThrownBy(waiting.created::join)
                    .hasCauseInstanceOf(PulsarClientException.TimeoutException.class);
        }
    }

    /** Once the key has loaded, a timeout that fires anyway, racing with its cancellation, changes nothing. */
    @Test(dataProvider = "keyTaskTiming")
    public void testFirstKeyLoadTimeoutDoesNotFailACreationWhoseKeyLoaded(boolean reconnect) throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            waiting.connect();
            TimerTask timeoutTask = waiting.timerTasks.get(0);
            Timeout timeout = waiting.timeouts.get(0);
            if (reconnect) {
                waiting.producer.connectionClosed(waiting.cnx, Optional.empty(), Optional.empty());
            }
            waiting.keyTask.get().run();
            verify(timeout, Mockito.atLeastOnce()).cancel();

            timeoutTask.run(timeout);
            if (reconnect) {
                assertThat(waiting.created).isNotDone();
                waiting.connect();
            }
            assertThat(waiting.created.get(10, TimeUnit.SECONDS)).isSameAs(waiting.producer);
        }
    }

    /** A reconnection while the key loads does not restart the wait: the deadline is the one of the creation. */
    @Test
    public void testReconnectDoesNotRestartTheFirstKeyLoadTimeout() throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            waiting.connect();
            waiting.producer.connectionClosed(waiting.cnx, Optional.empty(), Optional.empty());
            int scheduledTasks = waiting.timerTasks.size();
            waiting.connect();
            assertThat(waiting.timerTasks).hasSize(scheduledTasks);
            waiting.timerTasks.get(0).run(waiting.timeouts.get(0));
            assertThatThrownBy(waiting.created::join)
                    .hasCauseInstanceOf(PulsarClientException.TimeoutException.class);
        }
    }

    /** Closing the producer while it waits for the key also cancels the wait. */
    @Test
    public void testCloseCancelsTheFirstKeyLoadTimeout() throws Exception {
        try (ProducerWaitingForItsKey waiting = new ProducerWaitingForItsKey(null)) {
            waiting.connect();
            waiting.producer.closeAsync().get(10, TimeUnit.SECONDS);
            verify(waiting.timeouts.get(0)).cancel();
            waiting.timerTasks.get(0).run(waiting.timeouts.get(0));
            assertThatThrownBy(waiting.created::join)
                    .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
        }
    }

    /**
     * A connection failure that ends the creation runs the terminal cleanup; the key task scheduled by the
     * constructor must be cancelled by it, so it is scheduled before the producer connects.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testKeyTaskIsCancelledWhenTheConnectionFailsTheCreation() {
        PulsarClientImpl client = mockedPulsarClient();
        EventLoopGroup eventLoopGroup = client.eventLoopGroup();
        ScheduledFuture<?> keyTask = mock(ScheduledFuture.class);
        doReturn(keyTask).when(eventLoopGroup).scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any());
        when(client.getConnection(anyString(), anyInt())).thenReturn(
                FutureUtil.failedFuture(new PulsarClientException.AuthorizationException("not allowed")));
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setEncryptionKeys(new TreeSet<>(Collections.singleton("key")));
        conf.setCryptoKeyReader(mock(CryptoKeyReader.class));
        CompletableFuture<Producer<byte[]>> created = new CompletableFuture<>();

        ProducerImpl<byte[]> producer = new ProducerImpl<>(client, "persistent://public/default/connection-failure",
                conf, created, 0, Schema.BYTES, null, Optional.empty());

        assertTrue(created.isCompletedExceptionally(), "The creation must fail");
        assertThatThrownBy(created::join).hasCauseInstanceOf(PulsarClientException.AuthorizationException.class);
        assertEquals(producer.getState(), HandlerState.State.Failed);
        verify(keyTask).cancel(false);
        verify(client).cleanupProducer(producer);
    }

    /** A client mock whose stubs satisfy the {@link ProducerImpl} constructor. */
    private static PulsarClientImpl mockedPulsarClient() {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.newProducerId()).thenReturn(1L);
        when(client.getCnxPool()).thenReturn(mock(ConnectionPool.class));
        Timer timer = mock(Timer.class);
        when(timer.newTimeout(any(), anyLong(), any())).thenReturn(mock(Timeout.class));
        when(client.timer()).thenReturn(timer);
        ClientConfigurationData clientConfigurationData = new ClientConfigurationData();
        clientConfigurationData.setStatsIntervalSeconds(0);
        when(client.getConfiguration()).thenReturn(clientConfigurationData);
        when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
        EventLoopGroup eventLoopGroup = mock(EventLoopGroup.class);
        doReturn(mock(ScheduledFuture.class)).when(eventLoopGroup)
                .scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any());
        when(client.eventLoopGroup()).thenReturn(eventLoopGroup);
        return client;
    }

    /**
     * A producer mock built through the real constructor, so the {@code conf}, {@code log}, {@code client} and
     * {@code msgCrypto} fields hold real values instead of needing reflection: {@code conf.setMessageCrypto()}
     * installs a test crypto through the same constructor branch production uses.
     */
    private static ProducerImpl<byte[]> constructProducer(PulsarClientImpl client,
            ProducerConfigurationData conf) {
        return constructProducer(client, conf, Schema.BYTES, null);
    }

    @SuppressWarnings("unchecked")
    private static ProducerImpl<byte[]> constructProducer(PulsarClientImpl client,
            ProducerConfigurationData conf, ProducerInterceptors interceptors) {
        return constructProducer(client, conf, Schema.BYTES, interceptors);
    }

    @SuppressWarnings("unchecked")
    private static ProducerImpl<byte[]> constructProducer(PulsarClientImpl client,
            ProducerConfigurationData conf, Schema<byte[]> schema, ProducerInterceptors interceptors) {
        return mock(ProducerImpl.class, withSettings()
                .useConstructor(client, "persistent://public/default/producer-impl-test", conf,
                        new CompletableFuture<>(), 0, schema, interceptors, Optional.empty())
                .defaultAnswer(CALLS_REAL_METHODS));
    }

    private static BaseCommand parseCommand(ByteBuf frame) {
        try {
            frame.skipBytes(4);
            int commandSize = frame.readInt();
            BaseCommand command = new BaseCommand();
            command.parseFrom(frame, commandSize);
            command.materialize();
            return command;
        } finally {
            frame.release();
        }
    }

    @Test
    public void testReplicationSchemaRegistrationRetriesWithBackoff() throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(true)) {
            ProducerImpl<byte[]> producer = fixture.producer;
            CompletableFuture<?> blocked = producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            CompletableFuture<?> following = producer.newMessage().value(new byte[] {1}).sendAsync();
            for (int i = 0; i < 5; i++) {
                fixture.rejectSchema();
                assertThat(producer.getState()).isEqualTo(HandlerState.State.RegisteringSchema);
                assertThat(producer.pendingMessages.size()).isEqualTo(2);
                assertThat(blocked).isNotDone();
                assertThat(following).isNotDone();
                assertThat(fixture.writes).hasValue(0);
                long delay = Math.min(100L << i, 400L);
                assertThat(fixture.retryDelays.get(i)).isBetween(delay * 95 / 100, delay * 105 / 100);
                fixture.retries.get(i).run();
                assertThat(fixture.requests).hasSize(i + 2);
            }
            fixture.requests.get(5).complete(new byte[] {1});
            assertThat(producer.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(fixture.writes).hasValue(2);
            producer.ackReceived(fixture.cnx, 0, 0, 1, 0);
            producer.ackReceived(fixture.cnx, 1, 1, 1, 1);
            assertThat(blocked).isCompleted();
            assertThat(following).isCompleted();
            assertThat(producer.pendingMessages.size()).isZero();

            // A different schema conflict starts a fresh backoff sequence.
            producer.newMessage(Schema.BOOL).value(true).sendAsync();
            fixture.rejectSchema();
            assertThat(fixture.retryDelays.get(5)).isBetween(95L, 105L);
        }
    }

    @Test
    public void testSchemaRegistrationRetryStopsAfterProducerClose() throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(true)) {
            CompletableFuture<?> blocked = fixture.producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            fixture.rejectSchema();
            assertThat(fixture.retries).hasSize(1);
            fixture.producer.closeAsync().get(5, TimeUnit.SECONDS);
            fixture.retries.get(0).run();
            assertThat(fixture.requests).hasSize(1);
            assertThat(fixture.producer.getState()).isEqualTo(HandlerState.State.Closed);
            assertThat(blocked).isCompletedExceptionally();
            verify(fixture.retryTasks.get(0)).cancel(false);
            verify(fixture.cnx.channel(), never()).close();
        }
    }

    @DataProvider
    public Object[][] staleSchemaRetries() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "staleSchemaRetries")
    public void testSchemaRetryCannotInterruptAnotherRegistration(boolean nextMessage) throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(true)) {
            ProducerImpl<byte[]> producer = fixture.producer;
            producer.newMessage().value(new byte[] {0}).sendAsync();
            producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            fixture.rejectSchema();
            Runnable staleRetry = fixture.retries.get(0);
            // A checksum resend can start a new registration without changing the connection epoch.
            producer.recoverChecksumError(fixture.cnx, -1);
            assertThat(fixture.requests).hasSize(2);
            if (nextMessage) {
                fixture.requests.get(1).complete(new byte[] {1});
                producer.ackReceived(fixture.cnx, 0, 0, 1, 0);
                producer.ackReceived(fixture.cnx, 1, 1, 1, 1);
                producer.newMessage(Schema.BOOL).value(true).sendAsync();
                assertThat(fixture.requests).hasSize(3);
            }
            int requests = fixture.requests.size();
            int writes = fixture.writes.get();
            staleRetry.run();
            assertThat(fixture.requests).hasSize(requests);
            assertThat(producer.getState()).isEqualTo(HandlerState.State.RegisteringSchema);
            producer.newMessage().value(new byte[] {2}).sendAsync();
            assertThat(fixture.writes).hasValue(writes);
            verify(fixture.retryTasks.get(0)).cancel(false);
            verify(fixture.cnx.channel(), never()).close();
        }
    }

    @Test(dataProvider = "staleSchemaRetries")
    public void testStaleSchemaResponseCannotInterruptAnotherRegistration(boolean success) throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(true)) {
            ProducerImpl<byte[]> producer = fixture.producer;
            producer.newMessage().value(new byte[] {0}).sendAsync();
            producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            producer.recoverChecksumError(fixture.cnx, -1);
            assertThat(fixture.requests).hasSize(2);
            int writes = fixture.writes.get();
            if (success) {
                fixture.requests.get(0).complete(new byte[] {1});
            } else {
                fixture.requests.get(0).completeExceptionally(
                        new PulsarClientException.IncompatibleSchemaException("stale rejection"));
            }
            assertThat(producer.getState()).isEqualTo(HandlerState.State.RegisteringSchema);
            assertThat(fixture.retries).isEmpty();
            assertThat(fixture.writes).hasValue(writes);
            fixture.requests.get(1).complete(new byte[] {1});
            assertThat(producer.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(fixture.writes).hasValue(writes + 1);
        }
    }

    @Test(dataProvider = "staleSchemaRetries")
    public void testSchemaResponseAfterCloseIsIgnored(boolean success) throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(true)) {
            CompletableFuture<?> blocked = fixture.producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            fixture.producer.closeAsync().get(5, TimeUnit.SECONDS);
            if (success) {
                fixture.requests.get(0).complete(new byte[] {1});
            } else {
                fixture.requests.get(0).completeExceptionally(new PulsarClientException("late failure"));
            }
            assertThat(blocked).isCompletedExceptionally();
            assertThat(fixture.producer.getState()).isEqualTo(HandlerState.State.Closed);
            assertThat(fixture.retries).isEmpty();
            assertThat(fixture.writes).hasValue(0);
            verify(fixture.cnx.channel(), never()).close();
        }
    }

    @Test
    public void testSchemaResponseRecoversAfterPendingMessageFails() throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(false)) {
            ProducerImpl<byte[]> producer = fixture.producer;
            CompletableFuture<?> expired = producer.newMessage(Schema.STRING).value("expired").sendAsync();
            producer.failPendingMessages(null, new PulsarClientException.TimeoutException("send timed out"));
            producer.newMessage().value(new byte[] {1}).sendAsync();
            fixture.requests.get(0).complete(new byte[] {1});
            assertThat(expired).isCompletedExceptionally();
            assertThat(producer.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(fixture.writes).hasValue(1);
            assertThat(fixture.requests).hasSize(1);
        }
    }

    @Test
    public void testSchemaRetryDoesNotRequireBlockedMessageAtQueueHead() throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(true)) {
            ProducerImpl<byte[]> producer = fixture.producer;
            producer.newMessage().value(new byte[] {0}).sendAsync();
            producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            fixture.rejectSchema();
            fixture.retries.get(0).run();
            assertThat(fixture.requests).hasSize(2);
            fixture.requests.get(1).complete(new byte[] {1});
            assertThat(fixture.writes).hasValue(2);
            assertThat(producer.pendingMessages.size()).isEqualTo(2);
        }
    }

    @DataProvider
    public Object[][] transientSchemaErrors() {
        return new Object[][] {
                {false, new PulsarClientException("registration failed")},
                {true, new PulsarClientException("registration failed")},
                {false, new PulsarClientException.NotSupportedException("unsupported")},
                {true, new PulsarClientException.NotSupportedException("unsupported")}
        };
    }

    @Test(dataProvider = "transientSchemaErrors")
    public void testSchemaRegistrationErrorsUseBackoff(boolean replication, PulsarClientException error)
            throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(replication)) {
            ProducerImpl<byte[]> producer = fixture.producer;
            CompletableFuture<?> blocked = producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            producer.newMessage().value(new byte[] {1}).sendAsync();
            for (int i = 0; i < 5; i++) {
                fixture.requests.get(i).completeExceptionally(error);
                assertThat(fixture.requests).hasSize(i + 1);
                assertThat(fixture.retries).hasSize(i + 1);
                assertThat(blocked).isNotDone();
                assertThat(fixture.writes).hasValue(0);
                long delay = Math.min(100L << i, 400L);
                assertThat(fixture.retryDelays.get(i)).isBetween(delay * 95 / 100, delay * 105 / 100);
                fixture.retries.get(i).run();
            }
            fixture.requests.get(5).complete(new byte[] {1});
            assertThat(producer.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(fixture.writes).hasValue(2);
            producer.ackReceived(fixture.cnx, 0, 0, 1, 0);
            producer.ackReceived(fixture.cnx, 1, 1, 1, 1);
            assertThat(blocked).isCompleted();
        }
    }

    @Test
    public void testUnsupportedSchemaProtocolUsesBackoff() throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(false)) {
            when(fixture.cnx.getRemoteEndpointProtocolVersion()).thenReturn(0);
            CompletableFuture<?> blocked = fixture.producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            for (int i = 0; i < 3; i++) {
                assertThat(fixture.requests).isEmpty();
                assertThat(fixture.retries).hasSize(i + 1);
                assertThat(blocked).isNotDone();
                fixture.retries.get(i).run();
            }
            when(fixture.cnx.getRemoteEndpointProtocolVersion()).thenReturn(Commands.getCurrentProtocolVersion());
            fixture.retries.get(3).run();
            assertThat(fixture.requests).hasSize(1);
            fixture.requests.get(0).complete(new byte[] {1});
            assertThat(fixture.writes).hasValue(1);
        }
    }

    @Test
    public void testSchemaRetryRecoversAfterPendingMessageFails() throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(false)) {
            ProducerImpl<byte[]> producer = fixture.producer;
            CompletableFuture<?> expired = producer.newMessage(Schema.STRING).value("expired").sendAsync();
            fixture.requests.get(0).completeExceptionally(new PulsarClientException("registration failed"));
            producer.failPendingMessages(null, new PulsarClientException.TimeoutException("send timed out"));
            CompletableFuture<?> following = producer.newMessage().value(new byte[] {1}).sendAsync();
            assertThat(producer.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(fixture.writes).hasValue(1);
            verify(fixture.retryTasks.get(0)).cancel(false);
            fixture.retries.get(0).run();
            assertThat(expired).isCompletedExceptionally();
            assertThat(following).isNotDone();
            assertThat(producer.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(fixture.writes).hasValue(1);
        }
    }

    @DataProvider
    public Object[][] schemaTimeoutStates() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "schemaTimeoutStates")
    public void testSchemaTimeoutCallbackCanStartNewRegistration(boolean waitingForRetry) throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(false)) {
            ProducerImpl<byte[]> producer = fixture.producer;
            CompletableFuture<?> expired = producer.newMessage(Schema.STRING).value("expired").sendAsync();
            if (waitingForRetry) {
                fixture.requests.get(0).completeExceptionally(new PulsarClientException("registration failed"));
            }
            CompletableFuture<?> following = expired.handle((id, error) ->
                    producer.newMessage(Schema.BOOL).value(true).sendAsync()).thenCompose(future -> future);
            producer.failPendingMessages(null, new PulsarClientException.TimeoutException("send timed out"));
            assertThat(expired).isCompletedExceptionally();
            assertThat(fixture.requests).hasSize(2);
            assertThat(producer.getState()).isEqualTo(HandlerState.State.RegisteringSchema);
            if (waitingForRetry) {
                verify(fixture.retryTasks.get(0)).cancel(false);
                // Even a retry already dequeued by the event loop must not disturb the callback's registration.
                fixture.retries.get(0).run();
            } else {
                fixture.requests.get(0).complete(new byte[] {1});
            }
            assertThat(fixture.requests).hasSize(2);
            assertThat(producer.getState()).isEqualTo(HandlerState.State.RegisteringSchema);
            assertThat(fixture.writes).hasValue(0);
            fixture.requests.get(1).complete(new byte[] {2});
            producer.ackReceived(fixture.cnx, 1, 1, 1, 1);
            assertThat(following).isCompleted();
            assertThat(fixture.writes).hasValue(1);
        }
    }

    @DataProvider
    public Object[][] schemaRetryConnectionChanges() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "schemaRetryConnectionChanges")
    public void testSchemaRegistrationRetryIgnoresStaleConnection(boolean sameConnection) throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(true)) {
            fixture.producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            fixture.rejectSchema();
            assertThat(fixture.retries).hasSize(1);
            // Re-registering on a shared TCP connection must invalidate the old epoch too.
            fixture.producer.getConnectionHandler().switchClientCnx(sameConnection
                    ? fixture.cnx : mock(ClientCnx.class));
            fixture.retries.get(0).run();
            assertThat(fixture.requests).hasSize(1);
            assertThat(fixture.retries).hasSize(1);
            assertThat(fixture.producer.pendingMessages.size()).isEqualTo(1);
            verify(fixture.cnx.channel(), never()).close();
        }
    }

    @Test
    public void testOrdinaryProducerStillFailsIncompatibleSchema() throws Exception {
        try (SchemaRetryFixture fixture = new SchemaRetryFixture(false)) {
            CompletableFuture<?> blocked = fixture.producer.newMessage(Schema.STRING).value("blocked").sendAsync();
            fixture.rejectSchema();
            assertThatThrownBy(blocked::join)
                    .hasCauseInstanceOf(PulsarClientException.IncompatibleSchemaException.class);
            assertThat(fixture.retries).isEmpty();
            assertThat(fixture.producer.pendingMessages.size()).isZero();
            assertThat(fixture.producer.getState()).isEqualTo(HandlerState.State.Ready);
        }
    }

    private static final class SchemaRetryFixture implements AutoCloseable {
        private final ClientCnx cnx = mock(ClientCnx.class);
        private final ProducerImpl<byte[]> producer;
        private final List<CompletableFuture<byte[]>> requests = new ArrayList<>();
        private final List<Runnable> retries = new ArrayList<>();
        private final List<Long> retryDelays = new ArrayList<>();
        private final List<ScheduledFuture<?>> retryTasks = new ArrayList<>();
        private final AtomicInteger writes = new AtomicInteger();

        private SchemaRetryFixture(boolean replicationProducer) {
            PulsarClientImpl client = mockedPulsarClient();
            when(client.getMemoryLimitController()).thenReturn(new MemoryLimitController(0));
            when(client.getClientClock()).thenReturn(Clock.systemUTC());
            client.getConfiguration().setInitialBackoffIntervalNanos(TimeUnit.MILLISECONDS.toNanos(100));
            client.getConfiguration().setMaxBackoffIntervalNanos(TimeUnit.MILLISECONDS.toNanos(400));
            ProducerConfigurationData conf = new ProducerConfigurationData();
            conf.setBatchingEnabled(false);
            conf.setSendTimeoutMs(0);
            conf.setProducerName("schema-retry");
            conf.setReplProducer(replicationProducer);
            producer = constructProducer(client, conf);
            EventLoop eventLoop = mock(EventLoop.class);
            doAnswer(invocation -> {
                invocation.<Runnable>getArgument(0).run();
                return null;
            }).when(eventLoop).execute(any(Runnable.class));
            doAnswer(invocation -> {
                retries.add(invocation.getArgument(0));
                retryDelays.add(invocation.getArgument(1));
                ScheduledFuture<?> task = mock(ScheduledFuture.class);
                retryTasks.add(task);
                return task;
            }).when(eventLoop).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
            Channel channel = mock(Channel.class);
            when(channel.eventLoop()).thenReturn(eventLoop);
            ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
            when(ctx.channel()).thenReturn(channel);
            when(cnx.ctx()).thenReturn(ctx);
            when(cnx.channel()).thenReturn(channel);
            when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(Commands.getCurrentProtocolVersion());
            doAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                writes.incrementAndGet();
                return null;
            }).when(ctx).write(any(), any());
            doAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                writes.incrementAndGet();
                return null;
            }).when(ctx).writeAndFlush(any(), any());
            doAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                CompletableFuture<byte[]> response = new CompletableFuture<>();
                requests.add(response);
                return response;
            }).when(cnx).sendGetOrCreateSchema(any(), anyLong());
            doAnswer(invocation -> {
                ReferenceCountUtil.release(invocation.getArgument(0));
                return CompletableFuture.completedFuture(null);
            }).when(cnx).sendRequestWithId(any(), anyLong());
            producer.getConnectionHandler().switchClientCnx(cnx);
            producer.setState(HandlerState.State.Ready);
        }

        private void rejectSchema() {
            requests.get(requests.size() - 1).completeExceptionally(
                    new PulsarClientException.IncompatibleSchemaException("incompatible key schema"));
        }

        @Override
        public void close() {
            // Restore the mocked connection so close can clean up even after a stale-epoch test.
            producer.getConnectionHandler().setClientCnx(cnx);
            producer.closeAsync().join();
        }
    }

    /**
     * When encryption fails in any way, the partially built encrypted buffer must be released instead of
     * leaking; the source payload stays with the caller (the batch container decides its fate).
     */
    @Test
    public void testEncryptMessageReleasesPartialBufferOnFailure() throws Exception {
        MessageCrypto<?, ?> msgCrypto = mock(MessageCrypto.class);
        when(msgCrypto.getMaxOutputSize(anyInt())).thenReturn(64);
        doThrow(new RuntimeException("mocked encryption failure"))
                .when(msgCrypto).encrypt(any(), any(), any(), any(), any());
        ProducerConfigurationData conf = encryptedProducerConf();
        conf.setMessageCrypto(msgCrypto);
        ProducerImpl<byte[]> producer = constructProducer(mockedPulsarClient(), conf);

        ByteBuf partial = Unpooled.buffer(64);
        doReturn(partial).when(producer).allocateEncryptedBuffer(anyInt());

        ByteBuf source = Unpooled.buffer(8);
        assertThatThrownBy(() -> producer.encryptMessage(new MessageMetadata(), source))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("mocked encryption failure");
        assertEquals(partial.refCnt(), 0, "the partially built encrypted buffer must not leak");
        assertEquals(source.refCnt(), 1, "the source payload stays with the caller");
        source.release();
    }

    /** The SEND crypto-failure action returns the unencrypted source; the partial buffer must not leak. */
    @Test
    public void testEncryptMessageCryptoFailureActionSendReleasesPartialBuffer() throws Exception {
        MessageCrypto<?, ?> msgCrypto = mock(MessageCrypto.class);
        when(msgCrypto.getMaxOutputSize(anyInt())).thenReturn(64);
        doThrow(new PulsarClientException("mocked encryption failure"))
                .when(msgCrypto).encrypt(any(), any(), any(), any(), any());
        ProducerConfigurationData conf = encryptedProducerConf();
        conf.setMessageCrypto(msgCrypto);
        conf.setCryptoFailureAction(ProducerCryptoFailureAction.SEND);
        ProducerImpl<byte[]> producer = constructProducer(mockedPulsarClient(), conf);

        ByteBuf partial = Unpooled.buffer(64);
        doReturn(partial).when(producer).allocateEncryptedBuffer(anyInt());

        ByteBuf source = Unpooled.buffer(8);
        assertSame(producer.encryptMessage(new MessageMetadata(), source), source);
        assertEquals(partial.refCnt(), 0, "the partially built encrypted buffer must not leak");
        source.release();
    }

    /** A failed command serialization must release the payload instead of orphaning it. */
    @Test
    public void testSendMessageFailureReleasesPayload() throws Exception {
        ProducerImpl<byte[]> producer = mock(CALLS_REAL_METHODS);
        doThrow(new RuntimeException("mocked serialization failure"))
                .when(producer)
                .sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());

        ByteBuf payload = Unpooled.buffer(8);
        assertThatThrownBy(() -> producer.sendMessageOrReleasePayload(
                1, 1, 1, null, new MessageMetadata(), payload))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("mocked serialization failure");
        assertEquals(payload.refCnt(), 0, "the payload must be released on a failed serialization");
    }

    /** A failing compression stage must release the source payload the codec left with the caller. */
    @Test
    public void testApplyCompressionFailureReleasesSource() throws Exception {
        ProducerImpl<byte[]> producer = mock(CALLS_REAL_METHODS);
        doThrow(new RuntimeException("mocked compression failure"))
                .when(producer)
                .applyCompression(any());

        ByteBuf source = Unpooled.buffer(8);
        assertThatThrownBy(() -> producer.applyCompressionOrReleaseSource(source))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("mocked compression failure");
        assertEquals(source.refCnt(), 0, "the source payload must be released on a failed compression");
    }

    /** A failing encryption stage must release the source payload encryptMessage() left with the caller. */
    @Test
    public void testEncryptMessageFailureReleasesSource() throws Exception {
        ProducerImpl<byte[]> producer = mock(CALLS_REAL_METHODS);
        doThrow(new PulsarClientException("mocked encryption failure"))
                .when(producer)
                .encryptMessage(any(), any());

        ByteBuf source = Unpooled.buffer(8);
        assertThatThrownBy(() -> producer.encryptMessageOrReleaseSource(new MessageMetadata(), source))
                .isInstanceOf(PulsarClientException.class)
                .hasMessageContaining("mocked encryption failure");
        assertEquals(source.refCnt(), 0, "the source payload must be released on a failed encryption");
    }

    /**
     * An op whose command is deferred until the schema is registered holds its payload; when the op is
     * failed before the command was built (send timeout, producer close), recycle() must release it.
     */
    @Test
    public void testPendingSchemaOpPayloadReleasedOnFailure() {
        ByteBuf payload = Unpooled.buffer(8);
        ProducerImpl.OpSendMsg op = ProducerImpl.OpSendMsg.create(
                mock(LatencyHistogram.class),
                mock(MessageImpl.class),
                null,
                1L,
                mock(SendCallback.class));
        op.pendingPayload = payload;

        op.recycle();

        assertEquals(payload.refCnt(), 0, "the deferred payload must be released when the op is recycled");
    }

    /**
     * A deferred command whose first construction fails must keep the payload alive: the op stays pending
     * and the next resend (reconnect) rebuilds the command from the same buffer instead of touching a
     * released one.
     */
    @Test
    public void testDeferredCommandConstructionFailureThenRecovery() throws Exception {
        ProducerImpl<byte[]> producer = mock(CALLS_REAL_METHODS);
        AtomicInteger sendCalls = new AtomicInteger();
        ByteBufPair builtCmd = mock(ByteBufPair.class);
        doAnswer(invocation -> {
            if (sendCalls.incrementAndGet() == 1) {
                throw new RuntimeException("mocked header allocation failure");
            }
            return builtCmd;
        }).when(producer).sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());

        ByteBuf payload = Unpooled.buffer(8);
        ProducerImpl.OpSendMsg op = ProducerImpl.OpSendMsg.create(
                mock(LatencyHistogram.class),
                mock(MessageImpl.class),
                null,
                1L,
                mock(SendCallback.class));
        op.pendingPayload = payload;

        // First construction fails: the payload must stay with the op for the retry.
        assertThatThrownBy(() -> producer.buildDeferredCommand(op, new MessageMetadata(), 1, 1, 1, null, -1))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("mocked header allocation failure");
        assertEquals(payload.refCnt(), 1, "the payload must stay alive for the next resend");
        assertEquals(op.pendingPayload, payload, "the op keeps owning the deferred payload");
        assertNull(op.cmd);

        // The resend after reconnect rebuilds from the same buffer and hands it to the command.
        producer.buildDeferredCommand(op, new MessageMetadata(), 1, 1, 1, null, -1);
        assertEquals(op.cmd, builtCmd, "the retry must rebuild the command");
        assertNull(op.pendingPayload, "the payload's ownership moved into the command");
        // Recycling the op now must not release the payload again.
        op.recycle();
        assertEquals(payload.refCnt(), 1, "the payload belongs to the command now, not to the op");
        payload.release();
    }

    /**
     * Exercises the send-path wiring: {@code sendAsync()} itself must route through the stage helpers, so a
     * failing compression or serialization stage releases the payload buffers instead of orphaning them. The
     * helper-level tests above cannot detect a call site reverting to the bare method.
     */
    @Test
    public void testSendPathFailureReleasesPayloadThroughTheStageHelpers() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setCompressMinMsgBodySize(0);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(new MemoryLimitController(1024 * 1024));
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);

        // A failing compression stage must release the message payload and complete the callback: the stage
        // runs after canEnqueueRequest has acquired the send permit and reserved the memory, but before an op
        // exists to release them, so both the buffer release and the callback are part of the wiring under
        // test (leaving the future incomplete is the alternative this pins away).
        doThrow(new RuntimeException("mocked compression failure"))
                .when(producer).applyCompression(any());
        MessageImpl<byte[]> first = newMessage("first");
        SendCallback firstCallback = mock(SendCallback.class);
        producer.sendAsync(first, firstCallback);
        ArgumentCaptor<Throwable> compressionFailure = ArgumentCaptor.forClass(Throwable.class);
        verify(firstCallback).sendComplete(compressionFailure.capture(), any());
        assertTrue(String.valueOf(compressionFailure.getValue()).contains("mocked compression failure"),
                "the callback must be failed with the compression failure");
        assertEquals(first.getDataBuffer().refCnt(), 0,
                "the payload must be released by the compression stage");

        // A failing command serialization must release the compressed payload handed to it.
        ByteBuf compressed = Unpooled.buffer(8);
        doAnswer(invocation -> {
            ByteBuf source = invocation.getArgument(0);
            source.release();
            return compressed;
        }).when(producer).applyCompression(any());
        doAnswer(invocation -> invocation.getArgument(1)).when(producer).encryptMessage(any(), any());
        doThrow(new RuntimeException("mocked serialization failure"))
                .when(producer).sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());

        MessageImpl<byte[]> second = newMessage("second");
        SendCallback secondCallback = mock(SendCallback.class);
        producer.sendAsync(second, secondCallback);
        verify(secondCallback).sendComplete(any(), any());
        assertEquals(compressed.refCnt(), 0,
                "the compressed payload must be released by the serialization stage");
    }

    /**
     * Exercises the chunked send path: when a chunk's command serialization fails, the chunk slice's claim on
     * the shared payload buffer must be released by {@code sendMessageOrReleasePayload}. This cannot be detected
     * by the helper-level tests alone, because the call site is only reachable with chunking enabled and a
     * payload large enough to split.
     */
    @Test
    public void testChunkedSendFailureReleasesChunkSliceClaim() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setChunkingEnabled(true);
        conf.setCompressMinMsgBodySize(0);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(new MemoryLimitController(1024 * 1024));
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);
        // A small max message size forces the 10 KB payload into several chunks.
        ConnectionHandler connectionHandler = mock(ConnectionHandler.class);
        when(connectionHandler.getMaxMessageSize()).thenReturn(1024);
        doReturn(connectionHandler).when(producer).getConnectionHandler();
        // No-op compression, so the compressed payload is the message payload itself.
        doAnswer(invocation -> invocation.getArgument(0)).when(producer).applyCompression(any());
        doAnswer(invocation -> invocation.getArgument(1)).when(producer).encryptMessage(any(), any());
        doThrow(new RuntimeException("mocked chunk serialization failure"))
                .when(producer).sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());

        MessageImpl<byte[]> message = newMessage(new byte[10 * 1024]);
        ByteBuf payload = message.getDataBuffer();
        SendCallback callback = mock(SendCallback.class);
        producer.sendAsync(message, callback);

        ArgumentCaptor<Throwable> throwableCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(callback).sendComplete(throwableCaptor.capture(), any());
        assertTrue(throwableCaptor.getValue().getMessage().contains("mocked chunk serialization failure"));
        // The failing chunk's retained slice is released by the send-path helper and the base payload's own
        // claim by the chunk-loop failure handling. With no compression the base is the message payload
        // itself, so nothing may remain after the failure.
        assertEquals(payload.refCnt(), 0, "the failing chunk slice's claim must be released");
    }

    /**
     * When the whole payload is compressed before chunking, a failure on a middle chunk must release not only
     * the failing chunk's retained slice but also the base payload's own claim — the one the last chunk would
     * have carried. Otherwise the compressed base buffer leaks on every failed chunked send.
     */
    @Test
    public void testChunkedSendFailureReleasesCompressedBasePayload() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setChunkingEnabled(true);
        conf.setCompressMinMsgBodySize(0);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(new MemoryLimitController(1024 * 1024));
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);
        ConnectionHandler connectionHandler = mock(ConnectionHandler.class);
        when(connectionHandler.getMaxMessageSize()).thenReturn(1024);
        doReturn(connectionHandler).when(producer).getConnectionHandler();

        ByteBuf compressed = Unpooled.buffer(10 * 1024);
        compressed.writeBytes(new byte[10 * 1024]);
        doAnswer(invocation -> {
            ByteBuf source = invocation.getArgument(0);
            source.release();
            return compressed;
        }).when(producer).applyCompression(any());
        doAnswer(invocation -> invocation.getArgument(1)).when(producer).encryptMessage(any(), any());
        doThrow(new RuntimeException("mocked chunk serialization failure"))
                .when(producer).sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());

        SendCallback callback = mock(SendCallback.class);
        producer.sendAsync(newMessage(new byte[10 * 1024]), callback);
        verify(callback).sendComplete(any(), any());
        // The failing chunk's retained slice and the base payload's own claim must both be released.
        assertEquals(compressed.refCnt(), 0, "the compressed base payload must be released on a chunk failure");
    }

    /**
     * A compression failure on the non-batch path happens after canEnqueueRequest has already acquired the
     * send permit and reserved the message size in the client memory controller, but before any op exists to
     * release them through the send lifecycle. The failure must still complete the callback (otherwise the
     * returned future hangs) and return the accounting to its starting point, or repeated compression
     * failures exhaust the producer queue and the client memory limit.
     */
    @Test
    public void compressionFailureBeforeAnOpExistsReleasesPermitAndMemory() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setCompressMinMsgBodySize(0);
        // The default of 0 means an unbounded queue with no permit accounting to assert on.
        conf.setMaxPendingMessages(100);
        PulsarClientImpl client = mockedPulsarClient();
        MemoryLimitController memoryLimitController = new MemoryLimitController(1024 * 1024);
        when(client.getMemoryLimitController()).thenReturn(memoryLimitController);
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);
        doThrow(new RuntimeException("mocked compression failure"))
                .when(producer).applyCompression(any());

        int maxPermits = producer.availableSendPermitsForTesting();
        SendCallback callback = mock(SendCallback.class);
        producer.sendAsync(newMessage(new byte[16]), callback);

        ArgumentCaptor<Throwable> throwableCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(callback).sendComplete(throwableCaptor.capture(), any());
        assertTrue(String.valueOf(throwableCaptor.getValue()).contains("mocked compression failure"),
                "the callback must be failed with the compression failure");
        assertEquals(memoryLimitController.currentUsage(), 0,
                "the memory reserved by canEnqueueRequest must be released");
        assertEquals(producer.availableSendPermitsForTesting(), maxPermits,
                "the send permit acquired by canEnqueueRequest must be released");
    }

    /**
     * In non-blocking mode (the default) the chunk loop pre-acquires a send permit for every chunk of the
     * message before building any of them. A chunk-build failure used to strand the permits of the chunks
     * that were never going to be built — and their claims on the chunked-message context — permanently
     * shrinking the producer queue (failing the first of N chunks cost N - 1 permits). The failure handling
     * must return every pre-acquired permit: the failing chunk's own permit is released by the outer catch,
     * and the never-built chunks' permits here.
     */
    @Test
    public void chunkedNonBlockingFailureReturnsThePreAcquiredPermits() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setChunkingEnabled(true);
        conf.setCompressMinMsgBodySize(0);
        // The default of 0 means an unbounded queue: the permits this test asserts on only exist with a bound.
        conf.setMaxPendingMessages(100);
        PulsarClientImpl client = mockedPulsarClient();
        MemoryLimitController memoryLimitController = new MemoryLimitController(1024 * 1024);
        when(client.getMemoryLimitController()).thenReturn(memoryLimitController);
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);
        // A small max message size forces the 10 KB payload into several chunks.
        ConnectionHandler connectionHandler = mock(ConnectionHandler.class);
        when(connectionHandler.getMaxMessageSize()).thenReturn(1024);
        doReturn(connectionHandler).when(producer).getConnectionHandler();
        doAnswer(invocation -> invocation.getArgument(0)).when(producer).applyCompression(any());
        doAnswer(invocation -> invocation.getArgument(1)).when(producer).encryptMessage(any(), any());
        doThrow(new RuntimeException("mocked chunk serialization failure"))
                .when(producer).sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());

        int maxPermits = producer.availableSendPermitsForTesting();
        SendCallback callback = mock(SendCallback.class);
        producer.sendAsync(newMessage(new byte[10 * 1024]), callback);

        ArgumentCaptor<Throwable> chunkFailure = ArgumentCaptor.forClass(Throwable.class);
        verify(callback).sendComplete(chunkFailure.capture(), any());
        assertTrue(String.valueOf(chunkFailure.getValue()).contains("mocked chunk serialization failure"),
                "the chunk-build path must be the one that failed: " + chunkFailure.getValue());
        assertEquals(memoryLimitController.currentUsage(), 0,
                "the memory reserved for the message must be released");
        assertEquals(producer.availableSendPermitsForTesting(), maxPermits,
                "the permits pre-acquired for the never-built chunks must be released");
    }

    /**
     * The client memory for a chunked message is reserved once, by canEnqueueRequest before the chunk loop,
     * but released per chunk operation (every release site releases op.uncompressedSize). Every chunk op used
     * to carry the full message size, so each of the N chunk acks released the whole reservation again and the
     * memory gauge drifted low by (N - 1) sizes - silently disabling the client memory limit for chunked
     * producers. Only the last chunk's op may carry the size: the ops of one message must carry the
     * reservation exactly once in total.
     */
    @Test
    public void chunkedOpsCarryTheMemoryReservationExactlyOnce() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setChunkingEnabled(true);
        conf.setCompressMinMsgBodySize(0);
        conf.setMaxPendingMessages(100);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(new MemoryLimitController(1024 * 1024));
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);
        // A small max message size forces the 10 KB payload into several chunks.
        ConnectionHandler connectionHandler = mock(ConnectionHandler.class);
        when(connectionHandler.getMaxMessageSize()).thenReturn(1024);
        doReturn(connectionHandler).when(producer).getConnectionHandler();
        doAnswer(invocation -> invocation.getArgument(0)).when(producer).applyCompression(any());
        doAnswer(invocation -> invocation.getArgument(1)).when(producer).encryptMessage(any(), any());
        doAnswer(invocation -> {
            ByteBuf payload = invocation.getArgument(5);
            ByteBuf header = Unpooled.buffer();
            header.writeInt(4 + 4 + payload.readableBytes());
            header.writeInt(0);
            return ByteBufPair.get(header, payload);
        }).when(producer).sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());
        List<ProducerImpl.OpSendMsg> ops = new ArrayList<>();
        doAnswer(invocation -> {
            ops.add(invocation.getArgument(0));
            return null;
        }).when(producer).processOpSendMsg(any());

        int payloadSize = 10 * 1024;
        producer.sendAsync(newMessage(new byte[payloadSize]), mock(SendCallback.class));

        assertTrue(ops.size() > 1, "the payload must actually be split into chunks");
        for (int i = 0; i < ops.size(); i++) {
            ProducerImpl.OpSendMsg op = ops.get(i);
            boolean isLastChunk = op.chunkId == op.totalChunks - 1;
            assertEquals(op.uncompressedSize, isLastChunk ? payloadSize : 0,
                    "chunk " + op.chunkId + " of " + op.totalChunks
                            + " must carry the reservation only if it is the last chunk");
        }
        assertEquals(ops.stream().mapToLong(op -> op.uncompressedSize).sum(), payloadSize,
                "the chunk ops must carry the message's reservation exactly once in total");
        ops.forEach(op -> ReferenceCountUtil.safeRelease(op.cmd));
    }

    /**
     * In blocking mode the per-chunk canEnqueueRequest only fails on interruption, before taking that chunk's
     * permit and after the whole message's memory was reserved once. The failure branch used to release only
     * uncompressedSize - readStartIndex (leaking the already-chunked bytes on the memory gauge, since the
     * earlier chunk ops carry no share) and N - chunkId permits that were never acquired in blocking mode.
     * Triggered by setting the interrupt flag while chunk 0's command is being built: Semaphore.acquire()
     * throws immediately on an interrupt flag even with permits available.
     */
    @Test
    public void chunkedBlockingInterruptionReleasesTheWholeReservationAndNoForeignPermits() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setChunkingEnabled(true);
        conf.setCompressMinMsgBodySize(0);
        conf.setMaxPendingMessages(100);
        conf.setBlockIfQueueFull(true);
        PulsarClientImpl client = mockedPulsarClient();
        MemoryLimitController memoryLimitController = new MemoryLimitController(1024 * 1024);
        when(client.getMemoryLimitController()).thenReturn(memoryLimitController);
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);
        // A small max message size forces the 10 KB payload into several chunks.
        ConnectionHandler connectionHandler = mock(ConnectionHandler.class);
        when(connectionHandler.getMaxMessageSize()).thenReturn(1024);
        doReturn(connectionHandler).when(producer).getConnectionHandler();
        doAnswer(invocation -> invocation.getArgument(0)).when(producer).applyCompression(any());
        doAnswer(invocation -> invocation.getArgument(1)).when(producer).encryptMessage(any(), any());
        AtomicInteger sendCalls = new AtomicInteger();
        doAnswer(invocation -> {
            if (sendCalls.incrementAndGet() == 1) {
                // Chunk 0 is built normally; chunk 1's enqueue must observe the interrupt flag.
                Thread.currentThread().interrupt();
            }
            ByteBuf payload = invocation.getArgument(5);
            ByteBuf header = Unpooled.buffer();
            header.writeInt(4 + 4 + payload.readableBytes());
            header.writeInt(0);
            return ByteBufPair.get(header, payload);
        }).when(producer).sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());
        List<ProducerImpl.OpSendMsg> ops = new ArrayList<>();
        doAnswer(invocation -> {
            ops.add(invocation.getArgument(0));
            return null;
        }).when(producer).processOpSendMsg(any());

        int maxPermits = producer.availableSendPermitsForTesting();
        SendCallback callback = mock(SendCallback.class);
        try {
            producer.sendAsync(newMessage(new byte[10 * 1024]), callback);
        } finally {
            // canEnqueueRequest's interrupt handler restores the interrupt status; don't leak it to other tests.
            Thread.interrupted();
        }

        assertEquals(ops.size(), 1, "chunk 0 must have been built before the interruption failed chunk 1");
        verify(callback).sendComplete(any(), any());
        assertEquals(memoryLimitController.currentUsage(), 0,
                "the whole memory reservation must be released, including the already-chunked bytes");
        assertEquals(producer.availableSendPermitsForTesting(), maxPermits - 1,
                "only the built chunk's permit may still be held (by its own operation)");
        producer.releaseSemaphoreForSendOp(ops.get(0));
        assertEquals(producer.availableSendPermitsForTesting(), maxPermits,
                "completing the built chunk's op must return the queue to its starting point");
        ops.forEach(op -> ReferenceCountUtil.safeRelease(op.cmd));
    }

    /**
     * A message whose schema is not yet registered goes through the deferred-command branch of the real send
     * path: the op holds the encrypted payload (pendingPayload) instead of a command and builds it later via
     * rePopulate(). A failed first build must keep the payload with the op for the resend, and failing the op
     * before the command was built must release it.
     */
    @Test
    public void testDeferredSchemaOpWiringThroughSendPath() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(new MemoryLimitController(1024 * 1024));
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);
        // Keep the schema state non-Ready: the real populateMessageSchema would mark it Ready for the
        // matching schema, so the deferred branch would not run.
        doAnswer(invocation -> true).when(producer).populateMessageSchema(any(), any());
        doAnswer(invocation -> invocation.getArgument(1)).when(producer).encryptMessage(any(), any());
        AtomicReference<ProducerImpl.OpSendMsg> captured = new AtomicReference<>();
        doAnswer(invocation -> {
            captured.set(invocation.getArgument(0));
            return null;
        }).when(producer).processOpSendMsg(any());
        AtomicInteger sendCalls = new AtomicInteger();
        doAnswer(invocation -> {
            if (sendCalls.incrementAndGet() == 1) {
                throw new RuntimeException("mocked deferred header allocation failure");
            }
            ByteBuf payload = invocation.getArgument(5);
            ByteBuf header = Unpooled.buffer();
            header.writeInt(4 + 4 + payload.readableBytes());
            header.writeInt(0);
            return ByteBufPair.get(header, payload);
        }).when(producer).sendMessage(anyLong(), anyLong(), anyInt(), any(), any(), any());

        MessageImpl<byte[]> message = newMessage("deferred");
        ByteBuf payload = message.getDataBuffer();
        producer.sendAsync(message, mock(SendCallback.class));

        ProducerImpl.OpSendMsg op = captured.get();
        assertNotNull(op);
        assertNull(op.cmd, "the command must be deferred until the schema is registered");
        assertSame(op.pendingPayload, payload, "the op must own the deferred payload");
        assertNotNull(op.rePopulate);

        // First build fails: the payload stays with the op for the next resend.
        assertThatThrownBy(() -> op.rePopulate.run())
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("mocked deferred");
        assertEquals(payload.refCnt(), 1, "the payload must stay alive for the next resend");
        assertSame(op.pendingPayload, payload, "the op keeps owning the deferred payload");
        assertNull(op.cmd);

        // The resend after reconnect rebuilds from the same buffer and hands it to the command.
        op.rePopulate.run();
        assertNotNull(op.cmd);
        assertNull(op.pendingPayload, "the payload's ownership moved into the command");
        op.cmd.release();
        assertEquals(payload.refCnt(), 0, "the payload belongs to the command now, not to the op");
        op.recycle();

        // A second deferred op failed before the schema was registered (e.g. send timeout): recycle() must
        // release the deferred payload instead of orphaning it.
        MessageImpl<byte[]> secondMessage = newMessage("deferred-2");
        ByteBuf secondPayload = secondMessage.getDataBuffer();
        producer.sendAsync(secondMessage, mock(SendCallback.class));
        ProducerImpl.OpSendMsg secondOp = captured.get();
        assertSame(secondOp.pendingPayload, secondPayload);
        secondOp.recycle();
        assertEquals(secondPayload.refCnt(), 0,
                "the deferred payload must be released when the op is failed");
    }

    private static MessageImpl<byte[]> newMessage(String content) {
        MessageMetadata metadata = new MessageMetadata();
        metadata.setPublishTime(System.currentTimeMillis());
        return MessageImpl.create(metadata,
                ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8)), Schema.BYTES, null);
    }

    private static MessageImpl<byte[]> newMessage(byte[] content) {
        MessageMetadata metadata = new MessageMetadata();
        metadata.setPublishTime(System.currentTimeMillis());
        return MessageImpl.create(metadata, ByteBuffer.wrap(content), Schema.BYTES, null);
    }

    /**
     * Regression test for the send-timeout vs in-flight-write race (scenario B).
     *
     * <p>A batch frame is handed to a connection's event loop for writing, then the connection drops and the
     * producer enters the reconnect window ({@code cnx() == null}). If the send timeout fires in that window,
     * {@code failPendingMessages(null, ex)} runs on the timer thread. It must NOT release the op's cmd or recycle
     * the op there: the write may still be in-flight on the (old) connection's event loop, and releasing the
     * buffers on the timer thread would let new batches reuse (and overwrite) the memory that the in-flight write
     * is still reading, corrupting the frame. The cmd release and op recycle must be deferred to the write's event
     * loop so that they are serialized after the in-flight write.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testSendTimeoutDuringInFlightWriteDefersCmdRelease() throws Exception {
        ProducerImpl<byte[]> producer = Mockito.mock(ProducerImpl.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(false).when(producer).isBatchMessagingEnabled();
        Mockito.doNothing().when(producer).semaphoreRelease(Mockito.anyInt());

        PulsarClientImpl client = Mockito.mock(PulsarClientImpl.class);
        Mockito.when(client.getMemoryLimitController())
                .thenReturn(Mockito.mock(MemoryLimitController.class));
        FieldUtils.writeField(producer, "client", client, true);

        OpSendMsgQueue pendingQueue = new OpSendMsgQueue();
        FieldUtils.writeField(producer, "pendingMessages", pendingQueue, true);

        // The connection event loop the write was handed to. It is still in-flight (the write callback is queued
        // and has not run yet), so it must serialize the cmd release after the write.
        List<Runnable> submittedTasks = new ArrayList<>();
        EventLoop writeEventLoop = Mockito.mock(EventLoop.class);
        doAnswer(invocation -> {
            submittedTasks.add(invocation.getArgument(0));
            return null;
        }).when(writeEventLoop).execute(any(Runnable.class));

        ByteBufPair cmd = ByteBufPair.get(
                Unpooled.buffer().writeBytes("frame-header".getBytes(StandardCharsets.UTF_8)),
                Unpooled.buffer().writeBytes("batch-payload".getBytes(StandardCharsets.UTF_8)));
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        OpSendMsg op = OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class), msg, cmd, 1L, Mockito.mock(SendCallback.class));
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;
        OpSendMsg opSpy = spy(op);
        opSpy.writeEventLoop = writeEventLoop;
        pendingQueue.add(opSpy);

        // The send timeout fires on the timer thread while cnx() == null and the write is still in-flight.
        Thread timerThread = new Thread(() ->
                producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timeout")));
        timerThread.start();
        timerThread.join();

        // The timer thread must not have released the cmd or recycled the op: the buffers must stay alive until
        // the in-flight write completes, otherwise a new batch could reuse them and corrupt the frame.
        assertEquals(cmd.refCnt(), 1,
                "cmd must not be released on the timer thread while a write is in-flight");
        verify(opSpy, never()).recycle();
        assertEquals(submittedTasks.size(), 1,
                "cmd release must be deferred to the in-flight write's event loop");
        assertEquals(pendingQueue.size(), 0, "timed-out op must be removed from the pending queue");

        assertTrue(cmd.getFirst().readableBytes() > 0 && cmd.getSecond().readableBytes() > 0);

        submittedTasks.get(0).run();
        assertEquals(cmd.refCnt(), 0, "cmd must be released after the in-flight write completes");
        verify(opSpy).recycle();
    }

    /**
     * When an op was never handed to a connection (no write can be in-flight), the timeout path must keep
     * releasing the cmd and recycling the op inline to avoid holding them until the next event loop tick.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testSendTimeoutReleasesCmdInlineWhenNoWriteInFlight() throws Exception {
        ProducerImpl<byte[]> producer = Mockito.mock(ProducerImpl.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(false).when(producer).isBatchMessagingEnabled();
        Mockito.doNothing().when(producer).semaphoreRelease(Mockito.anyInt());

        PulsarClientImpl client = Mockito.mock(PulsarClientImpl.class);
        Mockito.when(client.getMemoryLimitController())
                .thenReturn(Mockito.mock(MemoryLimitController.class));
        FieldUtils.writeField(producer, "client", client, true);

        OpSendMsgQueue pendingQueue = new OpSendMsgQueue();
        FieldUtils.writeField(producer, "pendingMessages", pendingQueue, true);

        EventLoop writeEventLoop = Mockito.mock(EventLoop.class);
        doAnswer(invocation -> {
            fail("No task must be submitted to an event loop when the op was never written");
            return null;
        }).when(writeEventLoop).execute(any(Runnable.class));

        ByteBufPair cmd = ByteBufPair.get(
                Unpooled.buffer().writeBytes("frame-header".getBytes(StandardCharsets.UTF_8)),
                Unpooled.buffer().writeBytes("batch-payload".getBytes(StandardCharsets.UTF_8)));
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        OpSendMsg op = OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class), msg, cmd, 1L, Mockito.mock(SendCallback.class));
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;
        // writeEventLoop stays null: this op was queued while disconnected and never handed to a connection.
        pendingQueue.add(op);

        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timeout"));

        assertEquals(cmd.refCnt(), 0, "cmd must be released inline when no write is in-flight");
        assertEquals(pendingQueue.size(), 0);
    }

    /**
     * Verifies that {@link ProducerImpl#processOpSendMsg(OpSendMsg)} hands the op's cmd lifecycle to the
     * connection's event loop when it schedules the write, so that a later timeout on another thread can defer
     * the cmd release to the right event loop.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testProcessOpSendMsgTracksWriteEventLoop() throws Exception {
        ProducerImpl<byte[]> producer = Mockito.mock(ProducerImpl.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(false).when(producer).isBatchMessagingEnabled();
        Mockito.doReturn(HandlerState.State.Ready).when(producer).getState();

        List<Runnable> submittedTasks = new ArrayList<>();
        EventLoop eventLoop = Mockito.mock(EventLoop.class);
        doAnswer(invocation -> {
            submittedTasks.add(invocation.getArgument(0));
            return null;
        }).when(eventLoop).execute(any(Runnable.class));
        Channel channel = Mockito.mock(Channel.class);
        Mockito.when(channel.eventLoop()).thenReturn(eventLoop);
        ChannelHandlerContext ctx = Mockito.mock(ChannelHandlerContext.class);
        Mockito.when(ctx.channel()).thenReturn(channel);
        ClientCnx cnx = Mockito.mock(ClientCnx.class);
        Mockito.when(cnx.ctx()).thenReturn(ctx);
        Mockito.doReturn(cnx).when(producer).getCnxIfReady();

        ProducerStatsRecorder stats = Mockito.mock(ProducerStatsRecorder.class);
        FieldUtils.writeField(producer, "stats", stats, true);
        OpSendMsgQueue pendingQueue = new OpSendMsgQueue();
        FieldUtils.writeField(producer, "pendingMessages", pendingQueue, true);

        ByteBufPair cmd = ByteBufPair.get(
                Unpooled.buffer().writeBytes("frame-header".getBytes(StandardCharsets.UTF_8)),
                Unpooled.buffer().writeBytes("batch-payload".getBytes(StandardCharsets.UTF_8)));
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        OpSendMsg op = OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class), msg, cmd, 1L, Mockito.mock(SendCallback.class));
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;
        // Bypass the message-dependent paths (batch scheduling / schema registration / size checks) so the test
        // focuses on the write hand-off.
        op.msg = null;

        producer.processOpSendMsg(op);

        assertEquals(op.writeEventLoop, eventLoop,
                "processOpSendMsg must record the event loop the cmd is handed to for writing");
        assertEquals(submittedTasks.size(), 1, "a write must have been scheduled on the connection event loop");
        assertEquals(cmd.refCnt(), 2, "the write path must hold an extra reference on the cmd");
        verify(stats).updateNumMsgsSent(1, 0);
    }

    /**
     * If the connection's event loop rejects the write task (shutting down during a producer close or
     * reconnect), the catch of processOpSendMsg used to release only the permit and the memory: the cmd -
     * retained for a write that never got queued - leaked together with the chunked-message context claim,
     * and the op stayed in pendingMessages unrecycled. The catch must take the op back out of the queue,
     * drop the orphaned write reference, and release the op's own command.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void processOpSendMsgCatchReleasesCmdAndRemovesTheOpFromTheQueue() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        PulsarClientImpl client = mockedPulsarClient();
        Mockito.when(client.getMemoryLimitController())
                .thenReturn(Mockito.mock(MemoryLimitController.class));
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);

        // The event loop rejects every task: the deferred release falls back to inline.
        EventLoop eventLoop = Mockito.mock(EventLoop.class);
        Mockito.doThrow(new RejectedExecutionException("mocked event loop shutdown"))
                .when(eventLoop).execute(any(Runnable.class));
        Channel channel = Mockito.mock(Channel.class);
        Mockito.when(channel.eventLoop()).thenReturn(eventLoop);
        ChannelHandlerContext ctx = Mockito.mock(ChannelHandlerContext.class);
        Mockito.when(ctx.channel()).thenReturn(channel);
        ClientCnx cnx = Mockito.mock(ClientCnx.class);
        Mockito.when(cnx.ctx()).thenReturn(ctx);
        Mockito.doReturn(cnx).when(producer).getCnxIfReady();

        OpSendMsgQueue pendingQueue = producer.pendingMessages;

        ByteBufPair cmd = ByteBufPair.get(
                Unpooled.buffer().writeBytes("frame-header".getBytes(StandardCharsets.UTF_8)),
                Unpooled.buffer().writeBytes("batch-payload".getBytes(StandardCharsets.UTF_8)));
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        SendCallback callback = Mockito.mock(SendCallback.class);
        OpSendMsg op = OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class), msg, cmd, 1L, callback);
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;
        // Bypass the message-dependent paths (batch scheduling / schema registration / size checks) so the test
        // focuses on the write hand-off.
        op.msg = null;

        producer.processOpSendMsg(op);

        assertEquals(pendingQueue.size(), 0, "the failed op must be taken back out of the pending queue");
        assertEquals(pendingQueue.messagesCount(), 0, "the queue's message accounting must follow");
        assertEquals(cmd.refCnt(), 0,
                "both the op's reference and the orphaned write reference must be released");
        verify(callback).sendComplete(any(), any());
    }

    /**
     * The same failure path with a callback that throws: sendComplete runs application future handlers, and
     * the exception escaping it must not skip the cmd/op cleanup that follows - by then the op is already out
     * of the queue with its accounting released, so a skip would strand the buffers for good.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void processOpSendMsgCatchSurvivesAThrowingCallback() throws Exception {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        PulsarClientImpl client = mockedPulsarClient();
        Mockito.when(client.getMemoryLimitController())
                .thenReturn(Mockito.mock(MemoryLimitController.class));
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(ProducerImpl.State.Ready);

        EventLoop eventLoop = Mockito.mock(EventLoop.class);
        Mockito.doThrow(new RejectedExecutionException("mocked event loop shutdown"))
                .when(eventLoop).execute(any(Runnable.class));
        Channel channel = Mockito.mock(Channel.class);
        Mockito.when(channel.eventLoop()).thenReturn(eventLoop);
        ChannelHandlerContext ctx = Mockito.mock(ChannelHandlerContext.class);
        Mockito.when(ctx.channel()).thenReturn(channel);
        ClientCnx cnx = Mockito.mock(ClientCnx.class);
        Mockito.when(cnx.ctx()).thenReturn(ctx);
        Mockito.doReturn(cnx).when(producer).getCnxIfReady();

        OpSendMsgQueue pendingQueue = producer.pendingMessages;

        ByteBufPair cmd = ByteBufPair.get(
                Unpooled.buffer().writeBytes("frame-header".getBytes(StandardCharsets.UTF_8)),
                Unpooled.buffer().writeBytes("batch-payload".getBytes(StandardCharsets.UTF_8)));
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        SendCallback callback = Mockito.mock(SendCallback.class);
        Mockito.doThrow(new RuntimeException("mocked application callback failure"))
                .when(callback).sendComplete(any(), any());
        OpSendMsg op = OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class), msg, cmd, 1L, callback);
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;
        op.msg = null;

        producer.processOpSendMsg(op);

        assertEquals(pendingQueue.size(), 0, "the failed op must be taken back out of the pending queue");
        assertEquals(cmd.refCnt(), 0,
                "the cleanup must still run after the throwing callback");
        verify(callback).sendComplete(any(), any());
    }

    /**
     * Regression test for the stale write-callback window: an op is handed to connection A's event loop, then
     * re-sent on connection B after a reconnect (so {@code op.writeEventLoop} now points to B's loop), and the
     * send timeout disposes it deferred on B's loop while the callback queued on A's loop has still not run.
     * The stale callback must not write the released cmd or touch the recycled op; it must only drop the
     * reference it took when it was scheduled.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testStaleWriteCallbackSkipsDisposedOp() throws Exception {
        ProducerImpl<byte[]> producer = Mockito.mock(ProducerImpl.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(false).when(producer).isBatchMessagingEnabled();
        Mockito.doReturn(HandlerState.State.Ready).when(producer).getState();
        Mockito.doNothing().when(producer).semaphoreRelease(Mockito.anyInt());
        // The write callback logs through the instance logger, which a mock does not initialize.
        FieldUtils.writeField(producer, "log",
                Mockito.mock(io.github.merlimat.slog.Logger.class, Mockito.RETURNS_DEEP_STUBS), true);
        PulsarClientImpl client = Mockito.mock(PulsarClientImpl.class);
        Mockito.when(client.getMemoryLimitController())
                .thenReturn(Mockito.mock(MemoryLimitController.class));
        FieldUtils.writeField(producer, "client", client, true);

        List<Runnable> tasksOnLoopA = new ArrayList<>();
        EventLoop eventLoopA = Mockito.mock(EventLoop.class);
        doAnswer(invocation -> {
            tasksOnLoopA.add(invocation.getArgument(0));
            return null;
        }).when(eventLoopA).execute(any(Runnable.class));
        Channel channelA = Mockito.mock(Channel.class);
        Mockito.when(channelA.eventLoop()).thenReturn(eventLoopA);
        ChannelHandlerContext ctxA = Mockito.mock(ChannelHandlerContext.class);
        Mockito.when(ctxA.channel()).thenReturn(channelA);
        ClientCnx cnxA = Mockito.mock(ClientCnx.class);
        Mockito.when(cnxA.ctx()).thenReturn(ctxA);
        Mockito.doReturn(cnxA).when(producer).getCnxIfReady();

        ProducerStatsRecorder stats = Mockito.mock(ProducerStatsRecorder.class);
        FieldUtils.writeField(producer, "stats", stats, true);
        OpSendMsgQueue pendingQueue = new OpSendMsgQueue();
        FieldUtils.writeField(producer, "pendingMessages", pendingQueue, true);

        ByteBufPair cmd = ByteBufPair.get(
                Unpooled.buffer().writeBytes("frame-header".getBytes(StandardCharsets.UTF_8)),
                Unpooled.buffer().writeBytes("batch-payload".getBytes(StandardCharsets.UTF_8)));
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        OpSendMsg op = OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class), msg, cmd, 1L, Mockito.mock(SendCallback.class));
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;
        op.msg = null;

        // First write: the callback is queued on connection A's loop and has not run yet.
        producer.processOpSendMsg(op);
        Runnable staleWriteCallback = tasksOnLoopA.get(0);
        assertEquals(cmd.refCnt(), 2, "base reference + the reference taken for the write");

        // Reconnect: the op is re-sent on connection B, so the tracked write loop moves to B's loop.
        List<Runnable> tasksOnLoopB = new ArrayList<>();
        EventLoop eventLoopB = Mockito.mock(EventLoop.class);
        doAnswer(invocation -> {
            tasksOnLoopB.add(invocation.getArgument(0));
            return null;
        }).when(eventLoopB).execute(any(Runnable.class));
        op.writeEventLoop = eventLoopB;

        // The send timeout fires: the disposal is deferred to B's loop and recycles the op.
        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timeout"));
        assertEquals(tasksOnLoopB.size(), 1, "disposal must be deferred to the tracked write loop");
        tasksOnLoopB.get(0).run();
        assertEquals(cmd.refCnt(), 1, "only the stale callback's reference may remain");

        // The stale callback from A's loop finally runs: it must skip the recycled op and only drop its
        // own reference, instead of writing the released cmd or mutating the recycled op.
        staleWriteCallback.run();
        assertEquals(cmd.refCnt(), 0, "the stale callback must release exactly its own reference");
        assertEquals(op.sequenceId, -1L, "the recycled op must not have been touched by the stale callback");
        assertEquals(op.retryCount, 0, "the recycled op must not have been touched by the stale callback");
        assertEquals(op.firstSentAt, -1L, "the recycled op must not have been touched by the stale callback");
    }

    /**
     * The stale write callback must also skip the write when the op was re-sent on another connection but has
     * NOT been disposed yet: the op's {@code writeEventLoop} now points at the new connection's loop, so the
     * callback on the old connection must not write (that would double-send) and must not mutate the live op. It
     * must only drop the reference it took when it was scheduled.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testStaleWriteCallbackSkipsOpReSentOnAnotherLoop() throws Exception {
        ProducerImpl<byte[]> producer = Mockito.mock(ProducerImpl.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(false).when(producer).isBatchMessagingEnabled();
        Mockito.doReturn(HandlerState.State.Ready).when(producer).getState();
        Mockito.doNothing().when(producer).semaphoreRelease(Mockito.anyInt());
        FieldUtils.writeField(producer, "log",
                Mockito.mock(io.github.merlimat.slog.Logger.class, Mockito.RETURNS_DEEP_STUBS), true);
        PulsarClientImpl client = Mockito.mock(PulsarClientImpl.class);
        Mockito.when(client.getMemoryLimitController())
                .thenReturn(Mockito.mock(MemoryLimitController.class));
        FieldUtils.writeField(producer, "client", client, true);

        List<Runnable> tasksOnLoopA = new ArrayList<>();
        EventLoop eventLoopA = Mockito.mock(EventLoop.class);
        doAnswer(invocation -> {
            tasksOnLoopA.add(invocation.getArgument(0));
            return null;
        }).when(eventLoopA).execute(any(Runnable.class));
        Channel channelA = Mockito.mock(Channel.class);
        Mockito.when(channelA.eventLoop()).thenReturn(eventLoopA);
        ChannelHandlerContext ctxA = Mockito.mock(ChannelHandlerContext.class);
        Mockito.when(ctxA.channel()).thenReturn(channelA);
        ClientCnx cnxA = Mockito.mock(ClientCnx.class);
        Mockito.when(cnxA.ctx()).thenReturn(ctxA);
        Mockito.doReturn(cnxA).when(producer).getCnxIfReady();

        ProducerStatsRecorder stats = Mockito.mock(ProducerStatsRecorder.class);
        FieldUtils.writeField(producer, "stats", stats, true);
        OpSendMsgQueue pendingQueue = new OpSendMsgQueue();
        FieldUtils.writeField(producer, "pendingMessages", pendingQueue, true);

        ByteBufPair cmd = ByteBufPair.get(
                Unpooled.buffer().writeBytes("frame-header".getBytes(StandardCharsets.UTF_8)),
                Unpooled.buffer().writeBytes("batch-payload".getBytes(StandardCharsets.UTF_8)));
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        OpSendMsg op = OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class), msg, cmd, 1L, Mockito.mock(SendCallback.class));
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;
        op.msg = null;

        // First write on connection A: the callback is queued but has not run yet.
        producer.processOpSendMsg(op);
        Runnable staleWriteCallback = tasksOnLoopA.get(0);
        assertEquals(cmd.refCnt(), 2, "base reference + the reference taken for the write");

        // The op is re-sent on connection B: the tracked write loop moves to B's loop, but the op is NOT disposed
        // and op.cmd is unchanged.
        EventLoop eventLoopB = Mockito.mock(EventLoop.class);
        op.writeEventLoop = eventLoopB;

        // The stale callback from A finally runs. It must detect that this loop is no longer the op's write loop,
        // skip the write and drop only its own reference, without touching the live op.
        staleWriteCallback.run();
        assertEquals(cmd.refCnt(), 1, "the stale callback must release exactly its own reference");
        assertEquals(op.retryCount, 0, "the live op must not be mutated by the stale callback");
        assertEquals(op.firstSentAt, -1L, "the live op must not be mutated by the stale callback");
        // Skipping the stale write must not strand the message: the op stays pending, waiting for the
        // response of the write on the new connection (receipt, or a later timeout as the last resort).
        assertTrue(pendingQueue.peek() == op, "the live op must still be pending for the new write");
        assertEquals(pendingQueue.size(), 1);
    }

    /**
     * When the timeout fires while the current connection's event loop is shutting down (e.g. right after a
     * reconnect churn), the deferred failPendingMessages task would be rejected and dropped. The producer must
     * fall back to failing the pending messages inline instead of leaving them queued until the next timeout tick.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testFailPendingMessagesHandlesShuttingDownEventLoop() throws Exception {
        ProducerImpl<byte[]> producer = Mockito.mock(ProducerImpl.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(false).when(producer).isBatchMessagingEnabled();
        Mockito.doNothing().when(producer).semaphoreRelease(Mockito.anyInt());
        FieldUtils.writeField(producer, "log",
                Mockito.mock(io.github.merlimat.slog.Logger.class, Mockito.RETURNS_DEEP_STUBS), true);
        PulsarClientImpl client = Mockito.mock(PulsarClientImpl.class);
        Mockito.when(client.getMemoryLimitController())
                .thenReturn(Mockito.mock(MemoryLimitController.class));
        FieldUtils.writeField(producer, "client", client, true);

        OpSendMsgQueue pendingQueue = new OpSendMsgQueue();
        FieldUtils.writeField(producer, "pendingMessages", pendingQueue, true);

        // The current connection's event loop rejects new tasks (it is shutting down).
        EventLoop eventLoop = Mockito.mock(EventLoop.class);
        doThrow(new RejectedExecutionException("shutting down")).when(eventLoop).execute(any(Runnable.class));
        Channel channel = Mockito.mock(Channel.class);
        Mockito.when(channel.eventLoop()).thenReturn(eventLoop);
        ChannelHandlerContext ctx = Mockito.mock(ChannelHandlerContext.class);
        Mockito.when(ctx.channel()).thenReturn(channel);
        ClientCnx cnx = Mockito.mock(ClientCnx.class);
        Mockito.when(cnx.ctx()).thenReturn(ctx);

        ByteBufPair cmd = ByteBufPair.get(
                Unpooled.buffer().writeBytes("frame-header".getBytes(StandardCharsets.UTF_8)),
                Unpooled.buffer().writeBytes("batch-payload".getBytes(StandardCharsets.UTF_8)));
        MessageImpl<?> msg = Mockito.mock(MessageImpl.class);
        Mockito.when(msg.getUncompressedSize()).thenReturn(10);
        OpSendMsg op = OpSendMsg.create(
                Mockito.mock(LatencyHistogram.class), msg, cmd, 1L, Mockito.mock(SendCallback.class));
        op.totalChunks = 1;
        op.chunkId = 0;
        op.numMessagesInBatch = 1;
        // This op was never handed to a connection, so its disposal is safe inline.
        pendingQueue.add(op);

        producer.failPendingMessages(cnx, new PulsarClientException.TimeoutException("timeout"));

        assertEquals(pendingQueue.size(), 0, "pending messages must still be failed when the event loop is down");
        assertEquals(cmd.refCnt(), 0, "the cmd must be released inline when the event loop rejects the task");
    }

    @Test
    public void testAckReceivedDuplicateBehindPendingMessage() throws Exception {
        MemoryLimitController memory = new MemoryLimitController(1024 * 1024);
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setMaxPendingMessages(10);
        conf.setProducerName("dup-behind-pending-test");
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(HandlerState.State.Ready);

        Channel channel = mock(Channel.class);
        ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.channel()).thenReturn(channel);

        try {
            CompletableFuture<MessageId> initial = producer.newMessage().sequenceId(10L).value(new byte[16])
                    .sendAsync();
            producer.ackReceived(cnx, 10L, -1L, 1L, 0L);
            assertThat(initial).isCompletedWithValue(new MessageIdImpl(1L, 0L, 0));

            CompletableFuture<MessageId> pending = producer.newMessage().sequenceId(11L).value(new byte[32])
                    .sendAsync();
            CompletableFuture<MessageId> duplicate = producer.newMessage().sequenceId(5L).value(new byte[24])
                    .sendAsync();
            CompletableFuture<MessageId> later = producer.newMessage().sequenceId(12L).value(new byte[16])
                    .sendAsync();
            assertThat(producer.pendingMessages).hasSize(3);
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(7);
            assertThat(memory.currentUsage()).isEqualTo(72L);

            producer.ackReceived(cnx, 5L, -1L, -1L, -1L);

            assertThat(duplicate).as("duplicate must complete when broker sends its (-1, -1) receipt")
                    .isCompletedWithValue(new MessageIdImpl(-1L, -1L, 0));
            assertThat(pending).as("earlier pending message must stay pending").isNotDone();
            assertThat(later).as("later pending message must stay pending").isNotDone();
            assertThat(producer.pendingMessages).hasSize(2);
            assertThat(producer.pendingMessages.messagesCount()).isEqualTo(2);
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(8);
            assertThat(memory.currentUsage()).isEqualTo(48L);
            assertThat(producer.getLastSequenceId()).isEqualTo(10L);
            verify(channel, never()).close();

            producer.ackReceived(cnx, 11L, -1L, 1L, 1L);
            producer.ackReceived(cnx, 12L, -1L, 1L, 2L);
            assertThat(pending).isCompletedWithValue(new MessageIdImpl(1L, 1L, 0));
            assertThat(later).isCompletedWithValue(new MessageIdImpl(1L, 2L, 0));
            assertThat(producer.pendingMessages).isEmpty();
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(10);
            assertThat(memory.currentUsage()).isZero();
            assertThat(producer.getLastSequenceId()).isEqualTo(12L);
            verify(channel, never()).close();
        } finally {
            producer.failPendingMessages(null, new PulsarClientException("test cleanup"));
        }
    }

    @Test
    public void testAckReceivedDuplicateBatchBehindPendingMessage() {
        MemoryLimitController memory = new MemoryLimitController(1024 * 1024);
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(true);
        conf.setMaxPendingMessages(10);
        conf.setProducerName("dup-batch-behind-pending-test");
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(HandlerState.State.Ready);

        Channel channel = mock(Channel.class);
        ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.channel()).thenReturn(channel);

        SendCallback pendingCb = mock(SendCallback.class);
        SendCallback dupBatchCb = mock(SendCallback.class);
        SendCallback laterCb = mock(SendCallback.class);

        MessageImpl<byte[]> pendingMsg = newMessage(new byte[32]);
        MessageImpl<byte[]> dup1 = newMessage(new byte[16]);
        MessageImpl<byte[]> dup2 = newMessage(new byte[20]);
        MessageImpl<byte[]> laterMsg = newMessage(new byte[12]);

        OpSendMsg pendingOp = OpSendMsg.create(LatencyHistogram.NOOP, List.of(pendingMsg), null,
                11L, 12L, pendingCb, 0);
        pendingOp.numMessagesInBatch = 2;
        OpSendMsg dupBatchOp = OpSendMsg.create(LatencyHistogram.NOOP, List.of(dup1, dup2), null,
                5L, 6L, dupBatchCb, 0);
        dupBatchOp.numMessagesInBatch = 2;
        OpSendMsg laterOp = OpSendMsg.create(LatencyHistogram.NOOP, List.of(laterMsg), null,
                13L, laterCb, 0);
        laterOp.numMessagesInBatch = 1;

        assertThat(producer.getSemaphore().orElseThrow().tryAcquire(5)).isTrue();
        memory.forceReserveMemory(pendingOp.uncompressedSize + dupBatchOp.uncompressedSize + laterOp.uncompressedSize);
        producer.pendingMessages.add(pendingOp);
        producer.pendingMessages.add(dupBatchOp);
        producer.pendingMessages.add(laterOp);

        try {
            // A mismatched highestSequenceId must not match the non-head duplicate batch.
            producer.ackReceived(cnx, 5L, 99L, -1L, -1L);
            assertThat(producer.pendingMessages).containsExactly(pendingOp, dupBatchOp, laterOp);
            verify(dupBatchCb, never()).sendComplete(any(), any());
            verify(channel, never()).close();

            producer.ackReceived(cnx, 5L, 6L, -1L, -1L);

            assertThat(producer.pendingMessages).containsExactly(pendingOp, laterOp);
            assertThat(producer.pendingMessages.messagesCount()).isEqualTo(3);
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(7);
            assertThat(memory.currentUsage()).isEqualTo(pendingOp.uncompressedSize + laterOp.uncompressedSize);
            verify(dupBatchCb).sendComplete(any(), any());
            verify(pendingCb, never()).sendComplete(any(), any());
            verify(laterCb, never()).sendComplete(any(), any());
            assertThat(dup1.getMessageId()).isEqualTo(new BatchMessageIdImpl(-1L, -1L, 0, 0));
            assertThat(dup2.getMessageId()).isEqualTo(new BatchMessageIdImpl(-1L, -1L, 0, 1));
            verify(channel, never()).close();

            producer.ackReceived(cnx, 11L, 12L, 1L, 1L);
            producer.ackReceived(cnx, 13L, -1L, 1L, 2L);
            assertThat(producer.pendingMessages).isEmpty();
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(10);
            assertThat(memory.currentUsage()).isZero();
            verify(channel, never()).close();
        } finally {
            producer.failPendingMessages(null, new PulsarClientException("test cleanup"));
            ReferenceCountUtil.safeRelease(pendingMsg.getDataBuffer());
            ReferenceCountUtil.safeRelease(dup1.getDataBuffer());
            ReferenceCountUtil.safeRelease(dup2.getDataBuffer());
            ReferenceCountUtil.safeRelease(laterMsg.getDataBuffer());
        }
    }

    @Test
    public void testAckReceivedDuplicateBehindChunkedDuplicate() {
        MemoryLimitController memory = new MemoryLimitController(1024 * 1024);
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setChunkingEnabled(true);
        conf.setMaxPendingMessages(10);
        conf.setProducerName("dup-behind-chunked-test");
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(HandlerState.State.Ready);
        producer.getConnectionHandler().setMaxMessageSize(1024);

        Channel channel = mock(Channel.class);
        ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.channel()).thenReturn(channel);

        try {
            // Unanswered sequence 11, followed by two chunks for duplicate sequence 5 and single duplicate sequence 6.
            CompletableFuture<MessageId> pending11 = producer.newMessage().sequenceId(11L).value(new byte[16])
                    .sendAsync();
            CompletableFuture<MessageId> chunked = producer.newMessage().sequenceId(5L).value(new byte[1500])
                    .sendAsync();
            CompletableFuture<MessageId> laterDuplicate = producer.newMessage().sequenceId(6L).value(new byte[16])
                    .sendAsync();
            assertThat(producer.pendingMessages).hasSize(4);

            // Last chunk 1 gets an immediate (-1, -1) receipt while sequence 11 and chunk 0 are still writing.
            // FIFO matching removes chunk 0 first, so the chunked message does not complete early.
            producer.ackReceived(cnx, 5L, -1L, -1L, -1L);
            assertThat(chunked).isNotDone();
            assertThat(pending11).isNotDone();
            assertThat(producer.pendingMessages).hasSize(3);

            // Sequence 11 completes, leaving chunk 1 (sequence 5) at head ahead of sequence 6.
            producer.ackReceived(cnx, 11L, -1L, 1L, 0L);
            assertThat(pending11).isCompletedWithValue(new MessageIdImpl(1L, 0L, 0));
            assertThat(producer.pendingMessages).hasSize(2);

            // Duplicate receipt for sequence 6 (> head sequence 5) arrives before chunk 0's persisted receipt.
            producer.ackReceived(cnx, 6L, -1L, -1L, -1L);
            assertThat(laterDuplicate).isCompletedWithValue(new MessageIdImpl(-1L, -1L, 0));
            assertThat(chunked).isNotDone();
            assertThat(producer.pendingMessages).hasSize(1);
            verify(channel, never()).close();

            // Chunk 0's persisted receipt finally completes the chunked send with both chunk message IDs set.
            producer.ackReceived(cnx, 5L, -1L, 1L, 1L);
            assertThat(chunked).isCompletedWithValue(
                    new ChunkMessageIdImpl(new MessageIdImpl(-1L, -1L, 0), new MessageIdImpl(1L, 1L, 0)));
            assertThat(producer.pendingMessages).isEmpty();
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(10);
            assertThat(memory.currentUsage()).isZero();
            verify(channel, never()).close();
        } finally {
            producer.failPendingMessages(null, new PulsarClientException("test cleanup"));
        }
    }

    @Test
    public void testAckReceivedKeepsOutOfOrderSafeguards() {
        MemoryLimitController memory = new MemoryLimitController(1024 * 1024);
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setBatchingEnabled(false);
        conf.setMaxPendingMessages(10);
        conf.setProducerName("ack-safeguards-test");
        PulsarClientImpl client = mockedPulsarClient();
        when(client.getMemoryLimitController()).thenReturn(memory);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        ProducerImpl<byte[]> producer = constructProducer(client, conf);
        producer.setState(HandlerState.State.Ready);

        Channel channel = mock(Channel.class);
        ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.channel()).thenReturn(channel);

        try {
            CompletableFuture<MessageId> pending11 = producer.newMessage().sequenceId(11L).value(new byte[16])
                    .sendAsync();
            CompletableFuture<MessageId> pending5 = producer.newMessage().sequenceId(5L).value(new byte[16])
                    .sendAsync();
            CompletableFuture<MessageId> pending12 = producer.newMessage().sequenceId(12L).value(new byte[16])
                    .sendAsync();

            // A late persisted receipt for an earlier timed-out send with sequence 5 must not prematurely complete
            // the newer queued message with sequence 5 or close the connection.
            producer.ackReceived(cnx, 5L, -1L, 1L, 0L);
            assertThat(pending5).isNotDone();
            assertThat(producer.pendingMessages).hasSize(3);
            verify(channel, never()).close();

            // A late (-1, -1) receipt for a sequence not in pendingMessages is ignored as timed out.
            producer.ackReceived(cnx, 4L, -1L, -1L, -1L);
            assertThat(producer.pendingMessages).hasSize(3);
            verify(channel, never()).close();

            // A persisted receipt for a later sequence ID while an earlier message is unanswered still closes the
            // connection so the missing message is re-transmitted.
            producer.ackReceived(cnx, 12L, -1L, 1L, 2L);
            assertThat(pending12).isNotDone();
            assertThat(producer.pendingMessages).hasSize(3);
            verify(channel).close();

            // An unknown higher sequence ID still closes the connection even with (-1, -1).
            Channel channel2 = mock(Channel.class);
            when(cnx.channel()).thenReturn(channel2);
            producer.ackReceived(cnx, 99L, -1L, -1L, -1L);
            verify(channel2).close();

            // A mismatched highestSequenceId on the head still closes the connection.
            Channel channel3 = mock(Channel.class);
            when(cnx.channel()).thenReturn(channel3);
            producer.ackReceived(cnx, 11L, 99L, -1L, -1L);
            verify(channel3).close();

            assertThat(pending11).isNotDone();
        } finally {
            producer.failPendingMessages(null, new PulsarClientException("test cleanup"));
        }
    }
}
