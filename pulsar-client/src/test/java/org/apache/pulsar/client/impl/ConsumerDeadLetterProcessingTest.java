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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.Test;

public class ConsumerDeadLetterProcessingTest {
    private static final String TOPIC = "persistent://public/default/dlq-processing";
    private static final byte[] PAYLOAD = "same-original-payload".getBytes(StandardCharsets.UTF_8);
    private static final int MAX_REDELIVERIES = 2;

    private enum ChunkTimeout {
        SINGLE_TOPIC
    }

    private enum SendCompletion {
        SUCCESS,
        FAILURE
    }

    @Test(timeOut = 30000)
    public void testNegativeAckAtRedeliveryLimitSendsToDeadLetterTopic() throws Exception {
        try (Fixture fixture = new Fixture(null, false)) {
            fixture.deliver(MAX_REDELIVERIES, 0);
            Message<byte[]> message = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            MessageId id = message.getMessageId();
            message.release();
            fixture.nack(id);

            assertThat(fixture.sends).hasSize(1);
            fixture.completeSend(0, SendCompletion.SUCCESS);
            assertThat(fixture.redeliveries).isZero();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
        }
    }

    @Test(timeOut = 30000)
    public void testDirectDeadLetterFailureBatchesChunkRedelivery() throws Exception {
        try (Fixture fixture = new Fixture(ChunkTimeout.SINGLE_TOPIC, false)) {
            fixture.sourceEntries.clear();
            for (long entry = 1; entry <= 1001; entry++) {
                fixture.sourceEntries.add(entry);
            }
            fixture.deliverChunks(MAX_REDELIVERIES + 1);
            assertThat(fixture.sends).hasSize(1);
            assertThat(fixture.redeliveries).isZero();
            fixture.completeSend(0, SendCompletion.FAILURE);

            assertThat(fixture.acknowledgments).isEmpty();
            fixture.assertEntries(fixture.writtenEntries.stream().flatMap(List::stream).collect(Collectors.toList()));
            assertThat(fixture.writtenEntries).extracting(List::size).allMatch(size -> size > 0 && size <= 1000);
            // The fixture normally checks each command against the entire sequence on close.
            fixture.writtenEntries.clear();
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final ExecutorService executor = MoreExecutors.newDirectExecutorService();
        private final List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        private final List<BaseCommand> acknowledgments = new ArrayList<>();
        private final PulsarClientImpl client = mock(PulsarClientImpl.class);
        private final ConsumerImpl<byte[]> consumer;
        private int redeliveries;
        private Timeout lastTimeout;
        private final List<Long> sourceEntries;
        private final List<List<MessageIdData>> writtenEntries = new ArrayList<>();

        @SuppressWarnings("unchecked")
        private Fixture(ChunkTimeout timeoutMode, boolean groupAcknowledgments) throws Exception {
            // Other messages can be interleaved with the chunks.
            this.sourceEntries = timeoutMode == null ? Arrays.asList(1L) : new ArrayList<>(Arrays.asList(1L, 3L, 5L));
            ClientConfigurationData clientConf = new ClientConfigurationData();
            clientConf.setStatsIntervalSeconds(0);
            when(client.getConfiguration()).thenReturn(clientConf);
            Timer timer = mock(Timer.class);
            when(client.getTimer()).thenReturn(timer);
            when(client.timer()).thenReturn(timer);
            when(timer.newTimeout(any(TimerTask.class), anyLong(), any(TimeUnit.class)))
                    .thenAnswer(invocation -> {
                        Timeout timeout = mock(Timeout.class);
                        TimerTask task = invocation.getArgument(0);
                        when(timeout.task()).thenReturn(task);
                        lastTimeout = timeout;
                        return timeout;
                    });
            when(client.getCnxPool()).thenReturn(mock(ConnectionPool.class));
            EventLoopGroup eventLoopGroup = mock(EventLoopGroup.class);
            EventLoop eventLoop = mock(EventLoop.class);
            when(eventLoopGroup.next()).thenReturn(eventLoop);
            when(client.eventLoopGroup()).thenReturn(eventLoopGroup);
            when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
            when(client.getInternalExecutorService()).thenReturn(executor);
            when(client.getConnection(anyString(), anyInt())).thenReturn(new CompletableFuture<>());
            AtomicLong requests = new AtomicLong();
            when(client.newRequestId()).thenAnswer(invocation -> requests.incrementAndGet());
            ExecutorProvider external = mock(ExecutorProvider.class);
            when(external.getExecutor()).thenReturn(executor);

            Producer<byte[]> producer = mock(Producer.class);
            ProducerBuilderImpl<byte[]> producerBuilder = mock(ProducerBuilderImpl.class, RETURNS_SELF);
            doReturn(producerBuilder).when(client).newProducer(any(Schema.class));
            when(producerBuilder.createAsync()).thenReturn(CompletableFuture.completedFuture(producer));
            when(producer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
            when(producer.newMessage(any(Schema.class))).thenAnswer(invocation -> {
                TypedMessageBuilder<byte[]> builder = mock(TypedMessageBuilder.class, RETURNS_SELF);
                CompletableFuture<MessageId> send = new CompletableFuture<>();
                when(builder.sendAsync()).thenAnswer(sendInvocation -> {
                    sends.add(send);
                    return send;
                });
                return builder;
            });

            ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
            conf.setSubscriptionName("dlq-processing-sub");
            conf.setSubscriptionType(SubscriptionType.Shared);
            conf.setBatchIndexAckEnabled(true);
            conf.setPoolMessages(true);
            conf.setAcknowledgementsGroupTimeMicros(groupAcknowledgments ? TimeUnit.HOURS.toMicros(1) : 0);
            conf.setExpireTimeOfIncompleteChunkedMessageMillis(0);
            conf.setAckTimeoutMillis(1000);
            conf.setTickDurationMillis(1000);
            conf.setNegativeAckRedeliveryBackoff(count -> 0);
            conf.setDeadLetterPolicy(DeadLetterPolicy.builder()
                    .maxRedeliverCount(MAX_REDELIVERIES)
                    .deadLetterTopic(TOPIC + "-DLQ")
                    .build());
            consumer = ConsumerImpl.newConsumerImpl(client, TOPIC, conf, external, -1,
                    false, new CompletableFuture<>(), null, Schema.BYTES,
                    null, true);
            consumer.connectionOpened(newConnection()).get(1, TimeUnit.SECONDS);
        }

        private void completeSend(int index, SendCompletion completion) {
            if (completion == SendCompletion.SUCCESS) {
                sends.get(index).complete(new MessageIdImpl(9, index, -1));
            } else {
                sends.get(index).completeExceptionally(new IllegalStateException("Controlled DLQ send failure"));
            }
        }

        private void nack(MessageId id) throws Exception {
            consumer.negativeAcknowledge(id);
            lastTimeout.task().run(lastTimeout);
        }

        private void deliverChunks(int redeliveryCount) {
            for (int i = 0; i < sourceEntries.size(); i++) {
                deliver(redeliveryCount, i);
            }
        }

        private void deliver(int redeliveryCount, int chunkIndex) {
            MessageMetadata metadata = new MessageMetadata().setProducerName("dlq-processing-producer")
                    .setSequenceId(1).setPublishTime(1).setPartitionKey("key-0")
                    .setOrderingKey(new byte[] {0}).setEventTime(10);
            if (sourceEntries.size() > 1) {
                metadata.setUuid("chunked").setChunkId(chunkIndex).setNumChunksFromMsg(sourceEntries.size())
                        .setTotalChunkMsgSize(PAYLOAD.length * sourceEntries.size());
            }
            ByteBuf payload = Unpooled.wrappedBuffer(PAYLOAD);
            ByteBuf frame = null;
            try {
                frame = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
                CommandMessage command = new CommandMessage().setConsumerId(consumer.consumerId)
                        .setRedeliveryCount(redeliveryCount).setConsumerEpoch(consumer.getConsumerEpoch());
                command.setMessageId().setLedgerId(1).setEntryId(sourceEntries.get(chunkIndex));
                consumer.messageReceived(command, frame, consumer.getClientCnx());
            } finally {
                if (frame != null) {
                    frame.release();
                }
                payload.release();
            }
        }

        private ClientCnx newConnection() {
            ClientCnx connection = mock(ClientCnx.class);
            ChannelHandlerContext context = mock(ChannelHandlerContext.class);
            Channel channel = mock(Channel.class);
            ChannelPromise promise = mock(ChannelPromise.class);
            when(connection.ctx()).thenReturn(context);
            when(connection.channel()).thenReturn(channel);
            when(connection.getMaxMessageSize()).thenReturn(Commands.DEFAULT_MAX_MESSAGE_SIZE);
            when(connection.getRemoteEndpointProtocolVersion()).thenReturn(ProtocolVersion.v12_VALUE);
            when(context.channel()).thenReturn(channel);
            when(context.voidPromise()).thenReturn(promise);
            doAnswer(invocation -> completeWrite(invocation.getArgument(0), channel))
                    .when(context).writeAndFlush(any(ByteBuf.class), any(ChannelPromise.class));
            doAnswer(invocation -> completeWrite(invocation.getArgument(0), channel))
                    .when(context).writeAndFlush(any(ByteBuf.class));
            doAnswer(invocation -> completeWrite(invocation.getArgument(0), channel))
                    .when(context).write(any(ByteBuf.class), any(ChannelPromise.class));
            doAnswer(invocation -> completeWrite(invocation.getArgument(0), channel))
                    .when(context).write(any(ByteBuf.class));
            when(connection.sendRequestWithId(any(ByteBuf.class), anyLong())).thenAnswer(invocation -> {
                BaseCommand command = decodeAndRelease(invocation.getArgument(0));
                assertThat(command.getType()).isIn(BaseCommand.Type.SUBSCRIBE, BaseCommand.Type.CLOSE_CONSUMER);
                return CompletableFuture.<ProducerResponse>completedFuture(null);
            });
            return connection;
        }

        private ChannelPromise completeWrite(ByteBuf frame, Channel channel) {
            BaseCommand command = decodeAndRelease(frame);
            if (command.getType() == BaseCommand.Type.ACK) {
                acknowledgments.add(command);
                writtenEntries.add(command.getAck().getMessageIdsList());
            } else if (command.getType() == BaseCommand.Type.REDELIVER_UNACKNOWLEDGED_MESSAGES) {
                writtenEntries.add(command.getRedeliverUnacknowledgedMessages().getMessageIdsList());
                redeliveries++;
            }
            return new DefaultChannelPromise(channel, ImmediateEventExecutor.INSTANCE).setSuccess();
        }

        private void assertEntries(List<MessageIdData> ids) {
            assertThat(ids).extracting(MessageIdData::getLedgerId).containsOnly(1L);
            assertThat(ids).extracting(MessageIdData::getEntryId).containsExactlyInAnyOrderElementsOf(sourceEntries);
        }

        private static BaseCommand decodeAndRelease(ByteBuf frame) {
            try {
                frame.skipBytes(Integer.BYTES);
                int size = (int) frame.readUnsignedInt();
                BaseCommand command = new BaseCommand();
                command.parseFrom(frame, size);
                return command;
            } finally {
                frame.release();
            }
        }

        @Override
        public void close() throws Exception {
            try {
                for (CompletableFuture<MessageId> send : sends) {
                    send.complete(new MessageIdImpl(9, 1, -1));
                }
                CompletableFuture<Void> close = consumer.closeAsync();
                close.handle((ignored, exception) -> null).get(1, TimeUnit.SECONDS);
                writtenEntries.forEach(this::assertEntries);
            } finally {
                executor.shutdownNow();
            }
        }
    }
}
