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
package org.apache.pulsar.broker.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.intercept.BrokerInterceptorWithClassLoader;
import org.apache.pulsar.broker.intercept.BrokerInterceptors;
import org.apache.pulsar.broker.intercept.CounterBrokerInterceptor;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadata;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.intercept.InterceptException;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Commands.ChecksumType;
import org.apache.pulsar.common.protocol.PulsarDecoder;
import org.mockito.MockedStatic;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class PulsarCommandSenderImplTest {
    private EmbeddedChannel channel;
    private ServerCnx cnx;
    private PulsarCommandSenderImpl commandSender;
    private PulsarTestContext testContext;
    private final List<BaseCommand.Type> interceptedTypes = new ArrayList<>();

    @BeforeMethod
    public void setup() throws Exception {
        interceptedTypes.clear();
        channel = new EmbeddedChannel(new ChannelInboundHandlerAdapter());
        cnx = mock(ServerCnx.class);
        when(cnx.ctx()).thenReturn(channel.pipeline().firstContext());
        // an interceptor that builds another command on the same thread, as one that sends a message with a
        // producer does: the commands built by Commands share a thread-local instance
        BrokerInterceptor interceptor = mock(BrokerInterceptor.class);
        doAnswer(invocation -> {
            BaseCommand command = invocation.getArgument(0);
            interceptedTypes.add(command.getType());
            Commands.newSuccess(Long.MAX_VALUE).release();
            return null;
        }).when(interceptor).onPulsarCommand(any(), any());
        commandSender = new PulsarCommandSenderImpl(interceptor, cnx, null);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        try {
            if (channel != null) {
                channel.finishAndReleaseAll();
            }
        } finally {
            if (testContext != null) {
                testContext.close();
                testContext = null;
            }
        }
    }

    @Test
    public void testSendReceiptIsNotOverwrittenByInterceptor() {
        commandSender.sendSendReceiptResponse(1, 2, 3, 4, 5);

        BaseCommand response = readResponse();
        assertThat(interceptedTypes).containsExactly(BaseCommand.Type.SEND_RECEIPT);
        assertThat(response.getType()).isEqualTo(BaseCommand.Type.SEND_RECEIPT);
        assertThat(response.getSendReceipt()).satisfies(receipt -> {
            assertThat(receipt.getProducerId()).isEqualTo(1);
            assertThat(receipt.getSequenceId()).isEqualTo(2);
            assertThat(receipt.getHighestSequenceId()).isEqualTo(3);
            assertThat(receipt.getMessageId().getLedgerId()).isEqualTo(4);
            assertThat(receipt.getMessageId().getEntryId()).isEqualTo(5);
        });
    }

    @Test
    public void testPartitionMetadataResponseIsNotOverwrittenByInterceptor() {
        commandSender.sendPartitionMetadataResponse(7, 42);

        BaseCommand response = readResponse();
        assertThat(interceptedTypes).containsExactly(BaseCommand.Type.PARTITIONED_METADATA_RESPONSE);
        assertThat(response.getType()).isEqualTo(BaseCommand.Type.PARTITIONED_METADATA_RESPONSE);
        assertThat(response.getPartitionMetadataResponse().getRequestId()).isEqualTo(42);
        assertThat(response.getPartitionMetadataResponse().getPartitions()).isEqualTo(7);
    }

    @DataProvider
    public Object[][] serializationFailureIndexes() {
        return new Object[][] {{0}, {2}};
    }

    @Test(dataProvider = "serializationFailureIndexes")
    public void testLargeMessageSerializationFailureReleasesEntries(int failureIndex) throws Exception {
        createDispatchCommandSender();
        List<EntryImpl> entries = createDispatchEntries();
        List<ByteBuf> buffers = entries.stream().map(EntryImpl::getDataBuffer).toList();
        ByteBuf failedPayload = buffers.get(failureIndex);
        AtomicReference<ByteBuf> failedHeader = new AtomicReference<>();
        OutOfMemoryError allocationFailure = new OutOfMemoryError("Cannot allocate a message buffer pair");
        // The serializer uses a static allocator and recycler, without a local allocation-failure hook.
        // Fail only the pair allocation; command serialization and all buffer/entry cleanup run normally.
        try (MockedStatic<ByteBufPair> ignored = mockStatic(ByteBufPair.class, invocation -> {
            if (invocation.getMethod().getName().equals("get") && invocation.getArgument(1) == failedPayload) {
                failedHeader.set(invocation.getArgument(0));
                throw allocationFailure;
            }
            return invocation.callRealMethod();
        })) {
            ChannelPromise writePromise = dispatch(entries);
            channel.runPendingTasks();

            assertThat(failedHeader.get()).as("real serializer reached pair allocation").isNotNull();
            assertThat(failedHeader.get().refCnt()).as("serializer releases its header").isZero();
            assertThat(writePromise.isDone()).isTrue();
            assertThat(writePromise.isSuccess()).isFalse();
            assertThat(channel.isActive()).isFalse();
            assertThat(entries).allSatisfy(entry -> assertThat(entry.refCnt()).isZero());
            // EmbeddedChannel keeps already-written messages in its outbound queue, even after close.
            channel.finishAndReleaseAll();
            assertThat(buffers).allSatisfy(buffer -> assertThat(buffer.refCnt()).isZero());
        } finally {
            releaseDispatchEntries(entries, buffers);
        }
    }

    @Test(dataProvider = "serializationFailureIndexes")
    public void testInterceptorErrorReleasesUnwrittenHeader(int failureIndex) throws Exception {
        AtomicBoolean intercepted = new AtomicBoolean();
        OutOfMemoryError failure = new OutOfMemoryError("Interceptor failed after serialization");
        createDispatchCommandSender(createFailingMessageInterceptor(failureIndex, failure, intercepted));
        List<EntryImpl> entries = createDispatchEntries();
        List<ByteBuf> buffers = entries.stream().map(EntryImpl::getDataBuffer).toList();
        AtomicReference<ByteBuf> failedHeader = new AtomicReference<>();
        try (MockedStatic<ByteBufPair> ignored = recordMessageHeader(buffers.get(failureIndex), failedHeader)) {
            ChannelPromise writePromise = dispatch(entries);
            channel.runPendingTasks();

            assertThat(intercepted).isTrue();
            assertThat(failedHeader.get()).as("message was serialized before the interceptor failed").isNotNull();
            assertThat(writePromise.isDone()).isTrue();
            assertThat(writePromise.isSuccess()).isFalse();
            assertThat(channel.isActive()).isFalse();
            assertThat(entries).allSatisfy(entry -> assertThat(entry.refCnt()).isZero());
            channel.finishAndReleaseAll();
            assertThat(buffers).allSatisfy(buffer -> assertThat(buffer.refCnt()).isZero());
            assertThat(failedHeader.get().refCnt()).as("unwritten header is released").isZero();
        } finally {
            releaseDispatchEntries(entries, buffers);
            releaseRecordedHeader(failedHeader);
        }
    }

    @Test
    public void testInterceptorErrorKeepsPayloadWithEntry() throws Exception {
        AtomicBoolean intercepted = new AtomicBoolean();
        OutOfMemoryError failure = new OutOfMemoryError("Interceptor failed after serialization");
        createDispatchCommandSender(createFailingMessageInterceptor(0, failure, intercepted));
        List<EntryImpl> entries = createDispatchEntries();
        List<ByteBuf> buffers = entries.stream().map(EntryImpl::getDataBuffer).toList();
        ByteBuf payload = buffers.get(0);
        AtomicReference<ByteBuf> failedHeader = new AtomicReference<>();
        try (MockedStatic<ByteBufPair> ignored = recordMessageHeader(payload, failedHeader)) {
            assertThatThrownBy(() -> cnx.newMessageAndIntercept(1, 1, 0, 0, 0, payload, null,
                    "persistent://tenant/namespace/topic", 0)).isSameAs(failure);

            assertThat(intercepted).isTrue();
            assertThat(entries.get(0).refCnt()).isOne();
            assertThat(payload.refCnt()).as("entry still owns its payload after the failure").isOne();
            assertThat(failedHeader.get()).isNotNull();
            assertThat(failedHeader.get().refCnt()).as("unwritten header is released").isZero();
        } finally {
            releaseDispatchEntries(entries, buffers);
            releaseRecordedHeader(failedHeader);
        }
    }

    private static BrokerInterceptor createFailingMessageInterceptor(long entryId, Error failure,
                                                                     AtomicBoolean intercepted) {
        return new CounterBrokerInterceptor() {
            @Override
            public void onPulsarCommand(BaseCommand command, ServerCnx cnx) {
                if (command.getType() == BaseCommand.Type.MESSAGE
                        && command.getMessage().getMessageId().getEntryId() == entryId) {
                    intercepted.set(true);
                    throw failure;
                }
            }
        };
    }

    private static MockedStatic<ByteBufPair> recordMessageHeader(ByteBuf payload, AtomicReference<ByteBuf> header) {
        // Record the otherwise inaccessible header; allocation and all other static calls use the real code.
        return mockStatic(ByteBufPair.class, invocation -> {
            Object result = invocation.callRealMethod();
            if (invocation.getMethod().getName().equals("get") && invocation.getArgument(1) == payload) {
                header.set(invocation.getArgument(0));
            }
            return result;
        });
    }

    private static void releaseRecordedHeader(AtomicReference<ByteBuf> recordedHeader) {
        ByteBuf header = recordedHeader.get();
        if (header != null && header.refCnt() > 0) {
            header.release();
        }
    }

    @DataProvider
    public Object[][] closedChannel() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "closedChannel")
    public void testDispatchTransfersLargeBuffersToChannel(boolean closedChannel) throws Exception {
        createDispatchCommandSender();
        if (closedChannel) {
            channel.close();
        }
        List<EntryImpl> entries = createDispatchEntries();
        List<ByteBuf> buffers = entries.stream().map(EntryImpl::getDataBuffer).toList();
        try {
            ChannelPromise writePromise = dispatch(entries);
            channel.runPendingTasks();

            assertThat(writePromise.isDone()).isTrue();
            assertThat(writePromise.isSuccess()).isEqualTo(!closedChannel);
            assertThat(channel.isActive()).isEqualTo(!closedChannel);
            assertThat(entries).allSatisfy(entry -> assertThat(entry.refCnt()).isZero());
            for (int i = 0; i < buffers.size(); i++) {
                // Large buffers belong to the channel; small ones have already been copied and released.
                assertThat(buffers.get(i).refCnt()).isEqualTo(!closedChannel && i % 2 == 0 ? 1 : 0);
            }
            channel.finishAndReleaseAll();
            assertThat(buffers).allSatisfy(buffer -> assertThat(buffer.refCnt()).isZero());
        } finally {
            releaseDispatchEntries(entries, buffers);
        }
    }

    @Test
    public void coalescingKeepsNewOutputOutsideTheRequestPool() throws Exception {
        createDispatchCommandSender();
        var pool = PulsarByteBufAllocator.createRequestPool();
        channel.config().setAllocator(pool.allocator());
        var entries = createDispatchEntries();
        var buffers = entries.stream().map(EntryImpl::getDataBuffer).toList();
        try {
            var promise = dispatch(entries);
            channel.runPendingTasks();
            assertThat(promise.isSuccess()).isTrue();
            assertThat(channel.outboundMessages()).isNotEmpty();
            assertThat(pool.backend().pinnedDirectMemory()).isZero();
        } finally {
            releaseDispatchEntries(entries, buffers);
        }
    }

    private void releaseDispatchEntries(List<EntryImpl> entries, List<ByteBuf> buffers) {
        channel.finishAndReleaseAll();
        // Keep a failing test from leaking its orphaned references into later tests.
        entries.forEach(entry -> {
            if (entry.refCnt() > 0) {
                entry.release(entry.refCnt());
            }
        });
        buffers.forEach(buffer -> {
            if (buffer.refCnt() > 0) {
                buffer.release(buffer.refCnt());
            }
        });
    }

    private void createDispatchCommandSender() throws Exception {
        createDispatchCommandSender(null);
    }

    private void createDispatchCommandSender(BrokerInterceptor interceptor) throws Exception {
        channel.finishAndReleaseAll();
        testContext = PulsarTestContext.builderForNonStartableContext().brokerInterceptor(interceptor).build();
        // A non-started context skips PulsarService.start(), which installs the interceptor on BrokerService.
        testContext.getBrokerService().setInterceptor(interceptor);
        cnx = new ServerCnx(testContext.getPulsarService());
        cnx.setRemoteEndpointProtocolVersion(ProtocolVersion.v21.getValue());
        channel = new EmbeddedChannel(ByteBufPair.getEncoder(false), cnx);
        commandSender = (PulsarCommandSenderImpl) cnx.getCommandSender();
    }

    private static List<EntryImpl> createDispatchEntries() {
        List<EntryImpl> entries = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ByteBuf payload = Unpooled.buffer(i % 2 == 0 ? 4096 : 16);
            payload.writeZero(payload.capacity());
            MessageMetadata metadata = new MessageMetadata().setProducerName("producer").setSequenceId(i)
                    .setPublishTime(0);
            try {
                ByteBuf data = Commands.serializeMetadataAndPayload(ChecksumType.Crc32c, metadata, payload);
                try {
                    entries.add(EntryImpl.create(1, i, data));
                } finally {
                    data.release();
                }
            } finally {
                payload.release();
            }
        }
        return entries;
    }

    private ChannelPromise dispatch(List<EntryImpl> entries) {
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());
        for (int i = 0; i < entries.size(); i++) {
            batchSizes.setBatchSize(i, 1);
        }
        return commandSender.sendMessagesToConsumer(1, "persistent://tenant/namespace/topic", null, 0,
                entries, batchSizes, null, new InMemoryRedeliveryTracker(), 0);
    }

    @DataProvider
    public Object[][] interceptorCounts() {
        return new Object[][] {{2}, {3}};
    }

    @Test(dataProvider = "interceptorCounts")
    public void testSendReceiptIsPreservedAcrossInterceptors(int interceptorCount) {
        List<BaseCommand> interceptedCommands = installReentrantInterceptors(interceptorCount);

        commandSender.sendSendReceiptResponse(1, 2, 3, 4, 5);

        assertThat(interceptedCommands).hasSize(interceptorCount);
        interceptedCommands.add(readResponse());
        assertThat(interceptedCommands).allSatisfy(command -> {
            assertThat(command.getType()).isEqualTo(BaseCommand.Type.SEND_RECEIPT);
            assertThat(command.getSendReceipt()).satisfies(receipt -> {
                assertThat(receipt.getProducerId()).isEqualTo(1);
                assertThat(receipt.getSequenceId()).isEqualTo(2);
                assertThat(receipt.getHighestSequenceId()).isEqualTo(3);
                assertThat(receipt.getMessageId().getLedgerId()).isEqualTo(4);
                assertThat(receipt.getMessageId().getEntryId()).isEqualTo(5);
            });
        });
    }

    @Test(dataProvider = "interceptorCounts")
    public void testPartitionMetadataResponseIsPreservedAcrossInterceptors(int interceptorCount) {
        List<BaseCommand> interceptedCommands = installReentrantInterceptors(interceptorCount);

        commandSender.sendPartitionMetadataResponse(7, 42);

        assertThat(interceptedCommands).hasSize(interceptorCount);
        interceptedCommands.add(readResponse());
        assertThat(interceptedCommands).allSatisfy(command -> {
            assertThat(command.getType()).isEqualTo(BaseCommand.Type.PARTITIONED_METADATA_RESPONSE);
            assertThat(command.getPartitionMetadataResponse().getRequestId()).isEqualTo(42);
            assertThat(command.getPartitionMetadataResponse().getPartitions()).isEqualTo(7);
        });
    }

    @Test
    public void testInboundCommandMutationIsPreserved() {
        List<Long> requestIds = new ArrayList<>();
        BrokerInterceptor modifier = new CounterBrokerInterceptor() {
            @Override
            public void onPulsarCommand(BaseCommand command, ServerCnx cnx) {
                command.getPartitionMetadata().setRequestId(43);
                Commands.newSuccess(Long.MAX_VALUE).release();
            }
        };
        BrokerInterceptor observer = new CounterBrokerInterceptor() {
            @Override
            public void onPulsarCommand(BaseCommand command, ServerCnx cnx) {
                requestIds.add(command.getPartitionMetadata().getRequestId());
            }
        };
        BrokerInterceptors interceptors = createInterceptors(List.of(modifier, observer));
        EmbeddedChannel decoderChannel = new EmbeddedChannel(new PulsarDecoder() {
            @Override
            protected void messageReceived(BaseCommand command) {
            }

            @Override
            protected void interceptCommand(BaseCommand command) throws InterceptException {
                interceptors.onPulsarCommand(command, cnx);
            }

            @Override
            protected void handlePartitionMetadataRequest(CommandPartitionedTopicMetadata command) {
                requestIds.add(command.getRequestId());
            }
        });
        try {
            ByteBuf frame = Commands.newPartitionMetadataRequest("persistent://public/default/test", 42, true);
            frame.readInt();
            decoderChannel.writeInbound(frame);
            assertThat(requestIds).containsExactly(43L, 43L);
        } finally {
            decoderChannel.finishAndReleaseAll();
        }
    }

    private List<BaseCommand> installReentrantInterceptors(int interceptorCount) {
        List<BaseCommand> interceptedCommands = new ArrayList<>();
        List<BrokerInterceptor> interceptors = new ArrayList<>();
        for (int i = 0; i < interceptorCount; i++) {
            BrokerInterceptor interceptor = new CounterBrokerInterceptor() {
                @Override
                public void onPulsarCommand(BaseCommand command, ServerCnx cnx) {
                    interceptedCommands.add(new BaseCommand().copyFrom(command));
                    // Build another response on this thread, reusing both BaseCommand and its nested receipt.
                    Commands.newSendReceiptCommand(101, 102, 103, 104, 105);
                }
            };
            interceptors.add(interceptor);
        }
        commandSender = new PulsarCommandSenderImpl(createInterceptors(interceptors), cnx, null);
        return interceptedCommands;
    }

    private BrokerInterceptors createInterceptors(List<BrokerInterceptor> interceptors) {
        Map<String, BrokerInterceptorWithClassLoader> wrappers = new LinkedHashMap<>();
        for (int i = 0; i < interceptors.size(); i++) {
            wrappers.put("interceptor-" + i, new BrokerInterceptorWithClassLoader(interceptors.get(i), null));
        }
        return new BrokerInterceptors(wrappers);
    }

    private BaseCommand readResponse() {
        channel.runPendingTasks();
        ByteBuf frame = channel.readOutbound();
        assertThat(frame).isNotNull();
        try {
            frame.readInt();
            int commandSize = frame.readInt();
            BaseCommand command = new BaseCommand();
            command.parseFrom(frame, commandSize);
            return command;
        } finally {
            frame.release();
        }
    }
}
