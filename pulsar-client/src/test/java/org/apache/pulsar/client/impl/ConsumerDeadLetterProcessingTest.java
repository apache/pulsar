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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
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
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.DeadLetterProducerBuilderCustomizer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessagePayload;
import org.apache.pulsar.client.api.MessagePayloadContext;
import org.apache.pulsar.client.api.MessagePayloadProcessor;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.transaction.TransactionBuilderImpl;
import org.apache.pulsar.client.impl.transaction.TransactionCoordinatorClientImpl;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ConsumerDeadLetterProcessingTest {
    private static final String TOPIC = "persistent://public/default/dlq-processing";
    private static final byte[] PAYLOAD = "same-original-payload".getBytes(StandardCharsets.UTF_8);
    private static final MessageIdImpl ORIGINAL_ID = new MessageIdImpl(1, 1, -1);
    private static final int MAX_REDELIVERIES = 2;

    private enum ChunkTimeout {
        SINGLE_TOPIC, WITH_BACKOFF
    }

    private enum SendCompletion {
        SUCCESS,
        FAILURE,
        CANCELLATION
    }

    @DataProvider
    public Object[][] messageTypes() {
        return new Object[][] {{false}, {true}};
    }

    @DataProvider
    public Object[][] transactionAcknowledgmentTypes() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @DataProvider
    public Object[][] duplicateBatchMessages() {
        return new Object[][] {
                {MAX_REDELIVERIES, 1, false}, {MAX_REDELIVERIES, 2, false},
                {MAX_REDELIVERIES + 1, 1, false}, {MAX_REDELIVERIES + 1, 2, false},
                {MAX_REDELIVERIES, 1, true}, {MAX_REDELIVERIES, 2, true},
                {MAX_REDELIVERIES + 1, 1, true}, {MAX_REDELIVERIES + 1, 2, true}
        };
    }

    @DataProvider
    public Object[][] sendCompletions() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean reverseOrder : new boolean[] {false, true}) {
            for (SendCompletion completion : SendCompletion.values()) {
                cases.add(new Object[] {reverseOrder, SendCompletion.SUCCESS, completion});
                if (completion != SendCompletion.SUCCESS) {
                    cases.add(new Object[] {reverseOrder, completion, SendCompletion.SUCCESS});
                }
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @DataProvider
    public Object[][] chunkSendCompletions() {
        return new Object[][] {
                {SendCompletion.SUCCESS, false}, {SendCompletion.SUCCESS, true},
                {SendCompletion.FAILURE, false}, {SendCompletion.CANCELLATION, false}
        };
    }

    @DataProvider
    public Object[][] partialBatchSendFailures() {
        return new Object[][] {
                {new IllegalStateException("Controlled second DLQ message construction failure")},
                {new AssertionError("Controlled second DLQ message construction error")}
        };
    }

    @DataProvider
    public Object[][] staleDeliveries() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @DataProvider
    public Object[][] rejectedBatchNotifications() {
        return new Object[][] {{0}, {1}};
    }

    @DataProvider
    public Object[][] payloadProcessorFailures() {
        return new Object[][] {
                {MAX_REDELIVERIES, false}, {MAX_REDELIVERIES, true},
                {MAX_REDELIVERIES + 1, false}, {MAX_REDELIVERIES + 1, true}
        };
    }

    @DataProvider
    public Object[][] chunkTimeouts() {
        return new Object[][] {{ChunkTimeout.SINGLE_TOPIC}, {ChunkTimeout.WITH_BACKOFF}};
    }

    @Test(dataProvider = "chunkTimeouts", timeOut = 30000)
    public void testDisconnectedChunkTimeoutReleasesSequence(ChunkTimeout timeout) throws Exception {
        try (Fixture fixture = new Fixture(timeout, false)) {
            fixture.deliverChunks(MAX_REDELIVERIES);
            MessageId id = fixture.receiveChunk();
            ConsumerImpl<byte[]> consumer = fixture.consumer;
            consumer.connectionClosed(consumer.getClientCnx(), Optional.of(1000L), Optional.empty());
            assertThat(consumer.isConnected()).isFalse();
            expireMessage(consumer, id);
            consumer.connectionOpened(fixture.newConnection()).get(1, TimeUnit.SECONDS);

            assertThat(fixture.sends).isEmpty();
            assertThat(fixture.writtenEntries).isEmpty();
            assertThat(consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(consumer.unAckedChunkedMessageIdSequenceMap).isEmpty();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testChunkedNegativeAckDuringDeadLetterSend(boolean deserialize) throws Exception {
        try (Fixture fixture = new Fixture(ChunkTimeout.SINGLE_TOPIC, true)) {
            fixture.deliverChunks(MAX_REDELIVERIES);
            MessageId original = fixture.receiveChunk();
            MessageId id = deserialize ? MessageId.fromByteArray(original.toByteArray()) : original;
            fixture.nack(id);
            fixture.nack(id);
            assertThat(fixture.sends).hasSize(1);
            fixture.completeSend(0, SendCompletion.SUCCESS);
            fixture.nack(id);
            assertThat(fixture.writtenEntries).isEmpty();
            fixture.consumer.closeAsync().get(1, TimeUnit.SECONDS);
            assertThat(fixture.acknowledgments).hasSize(1);
            assertThat(fixture.redeliveries).isZero();
        }
    }

    @DataProvider
    public Object[][] reconsumeRedeliveryCounts() {
        return new Object[][] {{0, false}, {MAX_REDELIVERIES, false}, {MAX_REDELIVERIES, true}};
    }

    @Test(dataProvider = "reconsumeRedeliveryCounts", timeOut = 30000)
    public void testReconsumeLaterFailureThenRetryAcksAllChunks(int redeliveryCount, boolean redeliverBeforeRetry)
            throws Exception {
        try (Fixture fixture = new Fixture(ChunkTimeout.SINGLE_TOPIC, false, true)) {
            fixture.deliverChunks(redeliveryCount);
            Message<byte[]> message = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            try {
                CompletableFuture<Void> first = fixture.consumer.reconsumeLaterAsync(message, 1, TimeUnit.SECONDS);
                fixture.completeSend(0, SendCompletion.FAILURE);
                assertThat(first.isCompletedExceptionally()).isTrue();
                int nextSendIndex = 1;
                if (redeliveryCount == MAX_REDELIVERIES) {
                    assertThat(fixture.sends).hasSize(2);
                    fixture.completeSend(1, SendCompletion.FAILURE);
                    nextSendIndex = 2;
                }
                assertThat(fixture.redeliveries).isEqualTo(1);
                if (redeliverBeforeRetry) {
                    fixture.deliverChunks(MAX_REDELIVERIES + 1);
                    assertThat(fixture.sends).hasSize(3);
                    fixture.completeSend(nextSendIndex++, SendCompletion.FAILURE);
                    assertThat(fixture.redeliveries).isEqualTo(2);
                }
                assertThat(fixture.acknowledgments).isEmpty();

                CompletableFuture<Void> second = fixture.consumer.reconsumeLaterAsync(message, 1, TimeUnit.SECONDS);
                fixture.completeSend(nextSendIndex, SendCompletion.SUCCESS);
                second.get(1, TimeUnit.SECONDS);
                assertThat(fixture.acknowledgments).hasSize(1);
                assertThat(fixture.consumer.unAckedChunkedMessageIdSequenceMap).isEmpty();
            } finally {
                message.release();
            }
        }
    }

    @Test(dataProvider = "chunkTimeouts", timeOut = 30000)
    public void testReconnectBetweenAckTimeoutAndRedelivery(ChunkTimeout timeout) throws Exception {
        try (Fixture fixture = new Fixture(timeout, false)) {
            fixture.deliverChunks(MAX_REDELIVERIES);
            MessageId id = fixture.receiveChunk();
            ConsumerImpl<byte[]> consumer = fixture.consumer;
            fixture.onTimeout = () -> {
                consumer.connectionClosed(consumer.getClientCnx(), Optional.of(1000L), Optional.empty());
                consumer.connectionOpened(fixture.newConnection()).join();
            };
            expireMessage(consumer, id);
            assertThat(consumer.isConnected()).isTrue();
            assertThat(fixture.sends).isEmpty();
            assertThat(consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(fixture.redeliveries).isEqualTo(1);
            assertThat(consumer.unAckedChunkedMessageIdSequenceMap).isEmpty();
        }
    }

    @Test(timeOut = 30000)
    public void testFailedDeadLetterSendKeepsChunksForPendingAck() throws Exception {
        try (Fixture fixture = new Fixture(ChunkTimeout.SINGLE_TOPIC, true)) {
            fixture.deliverChunks(MAX_REDELIVERIES);
            MessageId id = fixture.receiveChunk();
            expireMessage(fixture.consumer, id);
            assertThat(fixture.sends).hasSize(1);

            fixture.consumer.acknowledgeAsync(MessageId.fromByteArray(id.toByteArray())).get(1, TimeUnit.SECONDS);
            fixture.completeSend(0, SendCompletion.FAILURE);
            assertThat(fixture.acknowledgments).isEmpty();
            fixture.consumer.closeAsync().get(1, TimeUnit.SECONDS);
            assertThat(fixture.acknowledgments).hasSize(1);
            assertThat(fixture.consumer.unAckedChunkedMessageIdSequenceMap).isEmpty();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testOldNegativeAckLeavesNewDeliveryQueued(boolean deserialize) throws Exception {
        try (Fixture fixture = new Fixture(ChunkTimeout.SINGLE_TOPIC, false)) {
            ConsumerImpl<byte[]> consumer = fixture.consumer;
            fixture.deliverChunks(MAX_REDELIVERIES);
            MessageId original = fixture.receiveChunk();
            consumer.negativeAcknowledge(deserialize ? MessageId.fromByteArray(original.toByteArray()) : original);
            Timeout oldNack = fixture.lastTimeout;

            consumer.connectionClosed(consumer.getClientCnx(), Optional.of(1000L), Optional.empty());
            consumer.connectionOpened(fixture.newConnection()).get(1, TimeUnit.SECONDS);
            fixture.deliverChunks(MAX_REDELIVERIES);
            oldNack.task().run(oldNack);

            fixture.assertNewDeliveryCanBeAcknowledged(original);
        }
    }

    @DataProvider
    public Object[][] queuedRedeliveries() {
        return new Object[][] {
                {ChunkTimeout.SINGLE_TOPIC, true}, {ChunkTimeout.SINGLE_TOPIC, false},
                {ChunkTimeout.WITH_BACKOFF, true}, {ChunkTimeout.WITH_BACKOFF, false}
        };
    }

    @Test(dataProvider = "queuedRedeliveries", timeOut = 30000)
    public void testOldTimeoutLeavesNewDeliveryQueued(ChunkTimeout timeout, boolean beforeTimeout) throws Exception {
        try (Fixture fixture = new Fixture(timeout, false)) {
            ConsumerImpl<byte[]> consumer = fixture.consumer;
            fixture.deliverChunks(MAX_REDELIVERIES);
            MessageId original = fixture.receiveChunk();
            consumer.connectionClosed(consumer.getClientCnx(), Optional.of(1000L), Optional.empty());
            ClientCnx next = fixture.newConnection();
            if (beforeTimeout) {
                consumer.connectionOpened(next).get(1, TimeUnit.SECONDS);
                fixture.deliverChunks(MAX_REDELIVERIES);
            } else {
                fixture.onTimeout = () -> {
                    consumer.connectionOpened(next).join();
                    // Queue a fresh delivery after the timeout interceptor and before the queue scan.
                    when(next.getRemoteEndpointProtocolVersion()).thenAnswer(invocation -> {
                        fixture.deliverChunks(0);
                        return ProtocolVersion.v12_VALUE;
                    }).thenReturn(ProtocolVersion.v12_VALUE);
                };
            }
            expireMessage(consumer, original);
            fixture.assertNewDeliveryCanBeAcknowledged(original);
        }
    }

    @Test(dataProvider = "chunkTimeouts", timeOut = 30000)
    public void testRedeliveredChunksGetTheirOwnAckTimeout(ChunkTimeout timeout) throws Exception {
        try (Fixture fixture = new Fixture(timeout, false)) {
            ConsumerImpl<byte[]> consumer = fixture.consumer;
            UnAckedMessageTracker tracker = consumer.getUnAckedMessageTracker();
            fixture.deliverChunks(MAX_REDELIVERIES - 1);
            MessageId original = fixture.receiveChunk();
            tick(tracker);
            consumer.connectionClosed(consumer.getClientCnx(), Optional.of(1000L), Optional.empty());
            consumer.connectionOpened(fixture.newConnection()).get(1, TimeUnit.SECONDS);
            fixture.deliverChunks(MAX_REDELIVERIES);
            MessageId redelivery = fixture.receiveChunk();
            assertThat(redelivery).isEqualTo(original).isNotSameAs(original);
            tick(tracker);
            assertThat(fixture.sends).isEmpty();
            assertThat(tracker.contains(redelivery)).isTrue();
            tick(tracker);
            assertThat(fixture.sends).hasSize(1);
            fixture.completeSend(0, SendCompletion.SUCCESS);
            assertThat(fixture.acknowledgments).hasSize(1);
        }
    }

    private static void tick(UnAckedMessageTracker tracker) throws Exception {
        tracker.timeout.task().run(tracker.timeout);
    }

    private static void expireMessage(ConsumerBase<?> consumer, MessageId id) throws Exception {
        UnAckedMessageTracker tracker = consumer.getUnAckedMessageTracker();
        assertThat(tracker.contains(id)).isTrue();
        tick(tracker);
        tick(tracker);
        assertThat(tracker.contains(id)).isFalse();
    }

    @Test(dataProvider = "chunkSendCompletions", timeOut = 30000)
    public void testChunkedDeadLetterOnAckTimeout(SendCompletion completion, boolean groupAcknowledgments)
            throws Exception {
        try (Fixture fixture = new Fixture(ChunkTimeout.SINGLE_TOPIC, groupAcknowledgments)) {
            fixture.deliverChunks(MAX_REDELIVERIES);
            MessageId id = fixture.receiveChunk();
            expireMessage(fixture.consumer, id);

            assertThat(fixture.sends).hasSize(1);
            assertThat(fixture.acknowledgments).isEmpty();
            assertThat(fixture.redeliveries).isZero();
            fixture.completeSend(0, completion);
            if (groupAcknowledgments) {
                assertThat(fixture.acknowledgments).isEmpty();
                assertThat(fixture.consumer.unAckedChunkedMessageIdSequenceMap).containsKey((ChunkMessageIdImpl) id);
                fixture.consumer.closeAsync().get(1, TimeUnit.SECONDS);
            }
            if (completion == SendCompletion.SUCCESS) {
                assertThat(fixture.acknowledgments).hasSize(1);
                assertThat(fixture.redeliveries).isZero();
            } else {
                assertThat(fixture.acknowledgments).isEmpty();
                assertThat(fixture.redeliveries).isEqualTo(1);
            }
            assertThat(fixture.consumer.unAckedChunkedMessageIdSequenceMap).isEmpty();
        }
    }

    @DataProvider
    public Object[][] chunkRedeliveryCounts() {
        return new Object[][] {{MAX_REDELIVERIES}, {MAX_REDELIVERIES + 1}};
    }

    @Test(dataProvider = "chunkRedeliveryCounts", timeOut = 30000)
    public void testDeadLetterFailureBatchesChunkRedelivery(int redeliveryCount) throws Exception {
        try (Fixture fixture = new Fixture(ChunkTimeout.SINGLE_TOPIC, false)) {
            fixture.sourceEntries.clear();
            for (long i = 0; i < 1001; i++) {
                fixture.sourceEntries.add(2 * i + 1);
            }
            fixture.deliverChunks(redeliveryCount);
            if (redeliveryCount == MAX_REDELIVERIES) {
                assertThat(fixture.sends).isEmpty();
                expireMessage(fixture.consumer, fixture.receiveChunk());
            }
            assertThat(fixture.sends).hasSize(1);
            assertThat(fixture.writtenEntries).isEmpty();
            fixture.completeSend(0, SendCompletion.FAILURE);

            assertThat(fixture.acknowledgments).isEmpty();
            fixture.assertEntries(fixture.writtenEntries.stream().flatMap(List::stream).toList());
            assertThat(fixture.writtenEntries).extracting(List::size)
                    .hasSizeGreaterThan(1)
                    .allMatch(size -> size > 0 && size <= 1000);
            // The fixture normally checks each command against the entire sequence on close.
            fixture.writtenEntries.clear();
        }
    }

    @Test(dataProvider = "duplicateBatchMessages", timeOut = 30000)
    public void testDuplicateBatchMessagesAreReleasedAndExcludedFromDeadLetter(int redeliveryCount,
                                                                             int acknowledgedMessages,
                                                                             boolean payloadProcessor)
            throws Exception {
        try (Fixture fixture = new Fixture(true, true)
                .withPayloadProcessor(payloadProcessor ? MessagePayloadProcessor.DEFAULT : null)) {
            ByteBuf original = fixture.deliver(0);
            for (int index = 0; index < 2; index++) {
                Message<byte[]> message = fixture.consumer.receive(1, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                try {
                    if (index < acknowledgedMessages) {
                        fixture.consumer.acknowledgeAsync(message).get(1, TimeUnit.SECONDS);
                    }
                } finally {
                    message.release();
                }
            }
            assertThat(original.refCnt()).isZero();

            ByteBuf redelivery = fixture.deliver(redeliveryCount);
            if (acknowledgedMessages == 2) {
                assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
                assertThat(fixture.sends).isEmpty();
            } else {
                assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID)).hasSize(1);
                if (redeliveryCount == MAX_REDELIVERIES) {
                    Message<byte[]> remaining = fixture.consumer.receive(1, TimeUnit.SECONDS);
                    assertThat(remaining).isNotNull();
                    remaining.release();
                    fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
                }
                assertThat(fixture.sends).hasSize(1);
                fixture.assertSentMetadata(1);
                fixture.completeSend(0, SendCompletion.SUCCESS);
                assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            }
            assertThat(fixture.consumer.numMessagesInQueue()).isZero();
            assertThat(redelivery.refCnt()).as("discarded duplicates have no application or DLQ buffer owner")
                    .isZero();
            assertThat(fixture.consumer.getAvailablePermits()).as("permits of two messages delivered twice")
                    .isEqualTo(4);
        }
    }

    @Test(dataProvider = "sendCompletions", timeOut = 30000)
    public void testBatchAcknowledgmentWaitsForEveryDeadLetterSend(boolean reverseOrder,
                                                                  SendCompletion firstCompletion,
                                                                  SendCompletion finalCompletion) throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            ByteBuf frame = fixture.deliver();
            assertThat(fixture.sends).hasSize(2);
            assertThat(frame.refCnt()).as("DLQ candidates are heap copies of the released original messages")
                    .isZero();
            int first = reverseOrder ? 1 : 0;
            int last = reverseOrder ? 0 : 1;
            fixture.completeSend(first, firstCompletion);
            assertThat(fixture.sends.get(last)).as("the remaining DLQ send is still pending").isNotDone();
            assertThat(fixture.acknowledgments).as("a pending send prevents acknowledgment of the batch")
                    .isEmpty();
            assertThat(fixture.redeliveries).as("failure or cancellation must wait for the remaining submitted send")
                    .isZero();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).containsKey(ORIGINAL_ID);
            fixture.assertSentMetadata(0, 1);

            fixture.completeSend(last, finalCompletion);
            if (firstCompletion == SendCompletion.SUCCESS && finalCompletion == SendCompletion.SUCCESS) {
                assertThat(fixture.acknowledgments).hasSize(1);
                assertThat(fixture.redeliveries).isZero();
                fixture.assertLastAcknowledgmentCoversEntry();
                assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            } else {
                assertThat(fixture.acknowledgments).as("failure or cancellation preserves the original batch")
                        .isEmpty();
                assertThat(fixture.redeliveries).as("retry is requested only after every submitted send completes")
                        .isEqualTo(1);
                assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).containsKey(ORIGINAL_ID);
            }
        }
    }

    @Test(timeOut = 30000)
    public void testPartialApplicationAcknowledgmentExcludesCachedBatchMessageFromDeadLetter() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            Message<byte[]> first = fixture.consumer.receive(1, TimeUnit.SECONDS);
            Message<byte[]> second = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(first).isNotNull();
            assertThat(second).isNotNull();
            MessageId secondMessageId = second.getMessageId();
            try {
                fixture.consumer.acknowledgeAsync(first).get(1, TimeUnit.SECONDS);
            } finally {
                first.release();
                second.release();
            }
            assertThat(frame.refCnt()).isZero();
            assertThat(fixture.acknowledgments).hasSize(1);
            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(secondMessageId));
            assertThat(fixture.sends).as("a message acknowledged after caching must not be republished to DLQ")
                    .hasSize(1);
            fixture.assertSentMetadata(1);
            fixture.completeSend(0, SendCompletion.SUCCESS);
            assertThat(fixture.acknowledgments).hasSize(2);
            fixture.assertLastAcknowledgmentCoversEntry();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
        }
    }

    @Test(timeOut = 30000)
    public void testConcurrentBatchIndexTimeoutsForwardEachMessageOnce() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.deliver(MAX_REDELIVERIES);
            Message<byte[]> first = fixture.consumer.receive(1, TimeUnit.SECONDS);
            Message<byte[]> second = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(first).isNotNull();
            assertThat(second).isNotNull();
            MessageId firstMessageId = first.getMessageId();
            MessageId secondMessageId = second.getMessageId();
            try {
                fixture.consumer.redeliverUnacknowledgedMessages(Set.of(firstMessageId, secondMessageId));
            } finally {
                first.release();
                second.release();
            }

            assertThat(fixture.sends)
                    .as("one DLQ send per cached batch message despite one timeout per batch index")
                    .hasSize(2);
            fixture.assertSentMetadata(0, 1);
            fixture.completeSend(0, SendCompletion.SUCCESS);
            fixture.completeSend(1, SendCompletion.SUCCESS);
            assertThat(fixture.acknowledgments).hasSize(1);
            assertThat(fixture.redeliveries).isZero();
            fixture.assertLastAcknowledgmentCoversEntry();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
        }
    }

    @Test(dataProvider = "partialBatchSendFailures", timeOut = 30000)
    public void testPartialBatchConstructionFailureDoesNotAcknowledgeSource(Throwable failure) throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.messageCreationFailure = failure;
            ByteBuf frame = fixture.deliver();
            assertThat(fixture.sends).as("the first send precedes failure constructing the second message")
                    .hasSize(1);
            assertThat(frame.refCnt()).isZero();
            assertThat(fixture.sends.get(0)).isNotDone();
            assertThat(fixture.acknowledgments).isEmpty();
            assertThat(fixture.redeliveries).as("construction failure must wait for the already submitted send")
                    .isZero();
            fixture.completeSend(0, SendCompletion.SUCCESS);
            assertThat(fixture.redeliveries).as("the failed batch is retried after its submitted send completes")
                    .isEqualTo(1);
            assertThat(fixture.acknowledgments).as("a partially submitted batch cannot acknowledge its source")
                    .isEmpty();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).containsKey(ORIGINAL_ID);
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testAcknowledgmentFromReceiveCallbackRemovesPublishedCandidates(boolean batch) throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            List<CompletableFuture<Void>> callbacks = new ArrayList<>();
            for (int index = 0; index < (batch ? 2 : 1); index++) {
                callbacks.add(fixture.consumer.receiveAsync().thenCompose(message -> {
                    try {
                        assertThat(message.getData()).isEqualTo(PAYLOAD);
                        return fixture.consumer.acknowledgeAsync(message);
                    } finally {
                        message.release();
                    }
                }));
            }
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            CompletableFuture.allOf(callbacks.toArray(CompletableFuture<?>[]::new)).get(1, TimeUnit.SECONDS);
            assertThat(fixture.sends).isEmpty();
            assertThat(fixture.acknowledgments).hasSize(batch ? 2 : 1);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(frame.refCnt()).isZero();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testCloseFromFirstReceiveCallbackDoesNotRepublishCandidates(boolean batch) throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            CompletableFuture<Void> callback = fixture.consumer.receiveAsync().thenCompose(message -> {
                try {
                    CompletableFuture<Void> close = fixture.consumer.closeAsync();
                    assertThat(message.getData()).isEqualTo(PAYLOAD);
                    return close;
                } finally {
                    message.release();
                }
            });
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            callback.get(1, TimeUnit.SECONDS);
            assertThat(fixture.sends).isEmpty();
            assertThat(fixture.acknowledgments).isEmpty();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(fixture.consumer.numMessagesInQueue()).as("close stops the remaining batch notifications")
                    .isZero();
            assertThat(frame.refCnt()).as("messages not submitted after the callback closes must be released")
                    .isZero();
        }
    }

    @Test(dataProvider = "staleDeliveries", timeOut = 30000)
    public void testStaleDeliveryDoesNotCacheDeadLetterMessages(boolean batch, boolean reconnect) throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            ClientCnx sourceConnection = fixture.consumer.getClientCnx();
            if (reconnect) {
                assertThat(fixture.consumer.changeToConnecting()).isTrue();
                fixture.consumer.connectionOpened(fixture.newConnection()).get(1, TimeUnit.SECONDS);
            } else {
                fixture.consumer.closeAsync().get(1, TimeUnit.SECONDS);
            }
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES + 1, sourceConnection);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(fixture.sends).isEmpty();
            assertThat(fixture.acknowledgments).isEmpty();
            assertThat(frame.refCnt()).as("a delivery from a stale connection must release its originals")
                    .isZero();
        }
    }

    @Test(dataProvider = "rejectedBatchNotifications", timeOut = 30000)
    public void testRejectedBatchNotificationReleasesUndeliveredMessages(int acceptedNotifications) throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.queueNotifications = true;
            fixture.notificationsBeforeRejection = acceptedNotifications;
            RejectedExecutionException failure = new RejectedExecutionException("Controlled notification rejection");
            fixture.notificationRejection = failure;
            assertThatThrownBy(() -> fixture.deliver(MAX_REDELIVERIES)).isSameAs(failure);
            ByteBuf frame = fixture.frames.get(0);
            assertThat(fixture.notifications).hasSize(acceptedNotifications);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID)).hasSize(2);
            fixture.runNotifications();
            for (int index = 0; index < acceptedNotifications; index++) {
                Message<byte[]> message = fixture.consumer.receive(1, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                message.release();
            }
            assertThat(frame.refCnt()).as("rejected and never submitted notifications release their messages")
                    .isZero();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testPayloadProcessorMessagesAreDeadLetteredAtMaximum(boolean batch) throws Exception {
        try (Fixture fixture = new Fixture(batch).withPayloadProcessor(MessagePayloadProcessor.DEFAULT)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            assertThat(fixture.sends).isEmpty();
            fixture.releaseApplicationMessages();
            assertThat(frame.refCnt()).as("DLQ candidates are copies of the released messages").isZero();

            fixture.forwardCachedCandidates(batch ? new int[] {0, 1} : new int[] {0});
            assertThat(fixture.acknowledgments).hasSize(1);
            fixture.assertLastAcknowledgmentCoversEntry();
            assertThat(fixture.redeliveries).isZero();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testPayloadProcessorMessagesAreNotDeliveredAboveMaximum(boolean batch) throws Exception {
        try (Fixture fixture = new Fixture(batch).withPayloadProcessor(MessagePayloadProcessor.DEFAULT)) {
            int numMessages = batch ? 2 : 1;
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES + 1);
            assertThat(fixture.consumer.numMessagesInQueue()).isZero();
            assertThat(fixture.consumer.getAvailablePermits()).as("permits of the messages that are not delivered")
                    .isEqualTo(numMessages);
            assertThat(frame.refCnt()).isZero();
            assertThat(fixture.sends).hasSize(numMessages);
            for (int index = 0; index < numMessages; index++) {
                assertThat(fixture.acknowledgments).as("a pending send prevents acknowledgment of the entry")
                        .isEmpty();
                fixture.completeSend(index, SendCompletion.SUCCESS);
            }
            assertThat(fixture.acknowledgments).hasSize(1);
            fixture.assertLastAcknowledgmentCoversEntry();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
        }
    }

    @Test(timeOut = 30000)
    public void testPayloadProcessorEntryIsCachedCompletelyBeforeDelivery() throws Exception {
        try (Fixture fixture = new Fixture(true).withPayloadProcessor(MessagePayloadProcessor.DEFAULT)) {
            CompletableFuture<Integer> cachedOnFirstDelivery = fixture.consumer.receiveAsync().thenApply(message -> {
                message.release();
                return fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID).size();
            });
            fixture.deliver(MAX_REDELIVERIES);
            assertThat(cachedOnFirstDelivery.get(1, TimeUnit.SECONDS))
                    .as("the first message can be negatively acknowledged as soon as it is delivered").isEqualTo(2);
            Message<byte[]> second = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(second).isNotNull();
            second.release();
        }
    }

    @Test(timeOut = 30000)
    public void testPayloadProcessorDoesNotCacheMessagesOfStaleConnection() throws Exception {
        try (Fixture fixture = new Fixture(false).withPayloadProcessor(MessagePayloadProcessor.DEFAULT)) {
            ClientCnx sourceConnection = fixture.consumer.getClientCnx();
            assertThat(fixture.consumer.changeToConnecting()).isTrue();
            fixture.consumer.connectionOpened(fixture.newConnection()).get(1, TimeUnit.SECONDS);

            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES + 1, sourceConnection);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(fixture.sends).isEmpty();
            assertThat(fixture.acknowledgments).isEmpty();
            assertThat(frame.refCnt()).isZero();
        }
    }

    @Test(timeOut = 30000)
    public void testAcknowledgingRestOfPayloadProcessorBatchRemovesDeadLetterCandidates() throws Exception {
        try (Fixture fixture = new Fixture(true, true).withPayloadProcessor(MessagePayloadProcessor.DEFAULT)) {
            fixture.deliver(MAX_REDELIVERIES - 1);
            MessageId first = fixture.receiveAndReleaseApplicationMessages().get(0);
            fixture.consumer.acknowledgeAsync(first).get(1, TimeUnit.SECONDS);

            // The acknowledgment of the first message is still pending, so only the second one is delivered again
            fixture.deliver(MAX_REDELIVERIES);
            Message<byte[]> second = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(second).isNotNull();
            MessageId secondMessageId = second.getMessageId();
            second.release();
            assertThat(((MessageIdAdv) secondMessageId).getBatchIndex()).isEqualTo(1);
            assertThat(fixture.consumer.numMessagesInQueue()).isZero();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID)).hasSize(1);

            fixture.consumer.acknowledgeAsync(secondMessageId).get(1, TimeUnit.SECONDS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages())
                    .as("DLQ candidates after all messages of the batch are acknowledged").isEmpty();
            fixture.consumer.getAcknowledgmentsGroupingTracker().flush();
            assertThat(fixture.acknowledgments).hasSize(1);
            fixture.assertLastAcknowledgmentCoversEntry();
        }
    }

    @Test(dataProvider = "payloadProcessorFailures", timeOut = 30000)
    public void testMessagesEmittedBeforePayloadProcessorFailureAreDeadLettered(int redeliveryCount,
                                                                                boolean batchIndexAckEnabled)
            throws Exception {
        MessagePayloadProcessor failingProcessor = new MessagePayloadProcessor() {
            @Override
            public <T> void process(MessagePayload payload, MessagePayloadContext context, Schema<T> schema,
                                    java.util.function.Consumer<Message<T>> messageConsumer) {
                messageConsumer.accept(context.getMessageAt(0, context.getNumMessages(), payload, true, schema));
                throw new IllegalStateException("Controlled payload processor failure");
            }
        };
        try (Fixture fixture = new Fixture(true).withPayloadProcessor(failingProcessor)) {
            fixture.consumer.conf.setBatchIndexAckEnabled(batchIndexAckEnabled);
            ByteBuf frame = fixture.deliver(redeliveryCount);
            // Without batch index acknowledgment, the rest is discarded with the acknowledgment of the entry
            int discards = batchIndexAckEnabled ? 1 : 0;
            assertThat(fixture.acknowledgments).as("discard of the message that was not emitted").hasSize(discards);
            if (batchIndexAckEnabled) {
                MessageIdData discarded = fixture.acknowledgments.get(0).getAck().getMessageIdAt(0);
                assertThat(discarded.getAckSetsCount()).isEqualTo(1);
                assertThat(discarded.getAckSetAt(0)).as("the emitted message stays unacknowledged").isEqualTo(1);
            }
            if (redeliveryCount == MAX_REDELIVERIES) {
                Message<byte[]> message = fixture.consumer.receive(1, TimeUnit.SECONDS);
                assertThat(message).as("message emitted before the failure").isNotNull();
                assertThat(message.getData()).isEqualTo(PAYLOAD);
                message.release();
                assertThat(fixture.sends).isEmpty();
                fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            }
            assertThat(fixture.consumer.numMessagesInQueue()).isZero();
            assertThat(fixture.consumer.getAvailablePermits()).as("permits of both messages").isEqualTo(2);
            assertThat(frame.refCnt()).isZero();

            fixture.assertSentMetadata(0);
            fixture.completeSend(0, SendCompletion.SUCCESS);
            assertThat(fixture.acknowledgments).hasSize(discards + 1);
            fixture.assertLastAcknowledgmentCoversEntry();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(fixture.redeliveries).isZero();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testProducerInitializationFailureDoesNotEscapeSynchronously(boolean batch) throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(batch, (context, builder) -> {
            customizations.incrementAndGet();
            throw new IllegalStateException("Controlled DLQ producer customization failure");
        })) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            fixture.releaseApplicationMessages();
            assertThat(frame.refCnt()).isZero();
            assertThatCode(() -> fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID)))
                    .doesNotThrowAnyException();
            assertThat(customizations.get()).isEqualTo(1);
            assertThat(fixture.sends).isEmpty();
            assertThat(fixture.acknowledgments).isEmpty();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).containsKey(ORIGINAL_ID);
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testProducerBackoffFailureCompletesProducerFuture(boolean batch) throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(batch, (context, builder) -> {
            if (customizations.incrementAndGet() == 2) {
                throw new IllegalStateException("Controlled DLQ producer retry customization failure");
            }
        }, true)) {
            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);
            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(fixture.scheduledTasks).hasSize(1);
            assertThatCode(() -> fixture.scheduledTasks.remove(0).run()).doesNotThrowAnyException();
            assertThat(customizations.get()).isEqualTo(2);
            assertThat(fixture.sends).isEmpty();
            assertThat(fixture.acknowledgments).isEmpty();
            assertThatThrownBy(() -> fixture.consumer.getDeadLetterProducer())
                    .as("the failed backoff retry must settle the producer future")
                    .isInstanceOf(ExecutionException.class);
            fixture.consumer.closeAsync().get(1, TimeUnit.SECONDS);
        }
    }

    @Test(dataProvider = "transactionAcknowledgmentTypes", timeOut = 30000)
    public void testTxnCommitRemovesDeadLetterCandidatesAfterAcknowledgments(boolean batch, boolean list)
            throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(frame.refCnt()).as("application release frees the original while the consumer stays open")
                    .isZero();
            List<MessageImpl<byte[]>> candidates =
                    fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID);
            TransactionControl transaction = fixture.newTransaction();
            CompletableFuture<Void> acknowledgment = fixture.acknowledge(messageIds, transaction, list);
            CompletableFuture<Void> commit = transaction.transaction.commit();

            assertThat(acknowledgment).as("the broker has not accepted the transactional acknowledgment")
                    .isNotDone();
            assertThat(transaction.commitRequests).as("commit waits for the acknowledgment receipt").isZero();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID))
                    .isSameAs(candidates);

            fixture.completeTransactionAcknowledgments();
            acknowledgment.get(1, TimeUnit.SECONDS);
            assertThat(transaction.commitRequests).isEqualTo(1);
            assertThat(commit).as("the coordinator has not committed the transaction").isNotDone();
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID))
                    .as("an acknowledgment receipt alone cannot discard DLQ candidates")
                    .isSameAs(candidates);

            transaction.commitResult.complete(null);
            commit.get(1, TimeUnit.SECONDS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages())
                    .as("successful commit removes acknowledged candidates before its future completes").isEmpty();
            assertThat(fixture.sends).isEmpty();
            assertThat(frame.refCnt()).isZero();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testTxnPartialBatchCommitExcludesOnlyCommittedMessage(boolean list) throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(frame.refCnt()).isZero();
            TransactionControl transaction = fixture.newTransaction();
            CompletableFuture<Void> acknowledgment = fixture.acknowledge(messageIds.subList(0, 1), transaction, list);
            fixture.completeTransactionAcknowledgments();
            acknowledgment.get(1, TimeUnit.SECONDS);
            CompletableFuture<Void> commit = transaction.transaction.commit();
            transaction.commitResult.complete(null);
            commit.get(1, TimeUnit.SECONDS);

            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).containsKey(ORIGINAL_ID);
            fixture.forwardCachedCandidates(1);
            assertThat(frame.refCnt()).isZero();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testTxnPartialCommitFiltersAlreadyScheduledDeadLetterForwarding(boolean list) throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(frame.refCnt()).isZero();
            TransactionControl transaction = fixture.newTransaction();
            CompletableFuture<Void> acknowledgment = fixture.acknowledge(messageIds.subList(0, 1), transaction, list);
            fixture.completeTransactionAcknowledgments();
            acknowledgment.get(1, TimeUnit.SECONDS);

            fixture.queueNotifications = true;
            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(fixture.notifications).as("DLQ forwarding captured the old candidates but has not sent them")
                    .hasSize(1);
            assertThat(fixture.sends).isEmpty();
            CompletableFuture<Void> commit = transaction.transaction.commit();
            transaction.commitResult.complete(null);
            commit.get(1, TimeUnit.SECONDS);

            fixture.runNotifications();
            assertThat(fixture.sends).as("the scheduled task must exclude the member committed after scheduling")
                    .hasSize(1);
            fixture.assertSentMetadata(1);
            fixture.completeSend(0, SendCompletion.SUCCESS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(frame.refCnt()).isZero();
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testTxnPartialBatchTransactionsCanCommitOutOfOrder(boolean reverseOrder) throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(frame.refCnt()).isZero();
            List<TransactionControl> transactions = List.of(fixture.newTransaction(), fixture.newTransaction());
            CompletableFuture<Void> firstAck =
                    fixture.acknowledge(messageIds.subList(0, 1), transactions.get(0), false);
            CompletableFuture<Void> secondAck =
                    fixture.acknowledge(messageIds.subList(1, 2), transactions.get(1), true);
            fixture.completeTransactionAcknowledgments();
            firstAck.get(1, TimeUnit.SECONDS);
            secondAck.get(1, TimeUnit.SECONDS);
            int first = reverseOrder ? 1 : 0;
            int second = 1 - first;
            CompletableFuture<Void> firstCommit = transactions.get(first).transaction.commit();
            transactions.get(first).commitResult.complete(null);
            firstCommit.get(1, TimeUnit.SECONDS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages())
                    .as("the other transaction still owns an uncommitted batch member").containsKey(ORIGINAL_ID);

            CompletableFuture<Void> secondCommit = transactions.get(second).transaction.commit();
            transactions.get(second).commitResult.complete(null);
            secondCommit.get(1, TimeUnit.SECONDS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages())
                    .as("both transactions can clean their member even if the first commit changes the candidate list")
                    .isEmpty();
            assertThat(fixture.sends).isEmpty();
        }
    }

    @Test(dataProvider = "transactionAcknowledgmentTypes", timeOut = 30000)
    public void testTxnAbortPreservesDeadLetterCandidates(boolean batch, boolean list) throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(frame.refCnt()).isZero();
            TransactionControl transaction = fixture.newTransaction();
            CompletableFuture<Void> acknowledgment = fixture.acknowledge(messageIds, transaction, list);
            CompletableFuture<Void> abort = transaction.transaction.abort();
            assertThat(transaction.abortRequests).as("abort waits for acknowledgment receipts").isZero();
            fixture.completeTransactionAcknowledgments();
            acknowledgment.get(1, TimeUnit.SECONDS);
            assertThat(transaction.abortRequests).isEqualTo(1);
            transaction.abortResult.complete(null);
            abort.get(1, TimeUnit.SECONDS);

            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).containsKey(ORIGINAL_ID);
            fixture.forwardCachedCandidates(batch ? new int[] {0, 1} : new int[] {0});
        }
    }

    @Test(dataProvider = "transactionAcknowledgmentTypes", timeOut = 30000)
    public void testTxnAckFailurePreservesDeadLetterCandidates(boolean batch, boolean list) throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(frame.refCnt()).isZero();
            TransactionControl transaction = fixture.newTransaction();
            CompletableFuture<Void> acknowledgment = fixture.acknowledge(messageIds, transaction, list);
            CompletableFuture<Void> commit = transaction.transaction.commit();
            IllegalStateException failure =
                    new IllegalStateException("Controlled transactional acknowledgment failure");
            fixture.transactionAcknowledgments.get(0).completeExceptionally(failure);
            fixture.completeTransactionAcknowledgments();
            assertThatThrownBy(() -> acknowledgment.get(1, TimeUnit.SECONDS)).hasCause(failure);
            assertThat(transaction.commitRequests).isZero();
            assertThat(transaction.abortRequests).as("a failed operation aborts rather than commits").isEqualTo(1);
            transaction.abortResult.complete(null);
            assertThatThrownBy(() -> commit.get(1, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.TransactionHasOperationFailedException.class);

            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).containsKey(ORIGINAL_ID);
            fixture.forwardCachedCandidates(batch ? new int[] {0, 1} : new int[] {0});
        }
    }

    @Test(dataProvider = "transactionAcknowledgmentTypes", timeOut = 30000)
    public void testTxnCommitFailurePreservesCandidatesUntilRetrySucceeds(boolean batch, boolean list)
            throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(frame.refCnt()).isZero();
            List<MessageImpl<byte[]>> candidates =
                    fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID);
            TransactionControl transaction = fixture.newTransaction();
            CompletableFuture<Void> acknowledgment = fixture.acknowledge(messageIds, transaction, list);
            fixture.completeTransactionAcknowledgments();
            acknowledgment.get(1, TimeUnit.SECONDS);
            CompletableFuture<Void> firstCommit = transaction.transaction.commit();
            IllegalStateException failure = new IllegalStateException("Controlled transaction commit failure");
            transaction.commitResult.completeExceptionally(failure);
            assertThatThrownBy(() -> firstCommit.get(1, TimeUnit.SECONDS)).hasCause(failure);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID))
                    .as("an uncertain commit result must preserve its candidates").isSameAs(candidates);

            transaction.commitResult = new CompletableFuture<>();
            CompletableFuture<Void> retry = transaction.transaction.commit();
            assertThat(transaction.commitRequests).isEqualTo(2);
            transaction.commitResult.complete(null);
            retry.get(1, TimeUnit.SECONDS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages())
                    .as("a later successful commit still runs the pending cleanup").isEmpty();
            assertThat(fixture.sends).isEmpty();
        }
    }

    @Test(dataProvider = "staleDeliveries", timeOut = 30000)
    public void testTxnCommitDoesNotRemoveReplacementCandidates(boolean batch, boolean reconnect) throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            ByteBuf original = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(original.refCnt()).isZero();
            List<MessageImpl<byte[]>> originalCandidates =
                    fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID);
            TransactionControl transaction = fixture.newTransaction();
            CompletableFuture<Void> acknowledgment = fixture.acknowledge(messageIds, transaction, true);
            fixture.completeTransactionAcknowledgments();
            acknowledgment.get(1, TimeUnit.SECONDS);
            CompletableFuture<Void> commit = transaction.transaction.commit();
            if (reconnect) {
                assertThat(fixture.consumer.changeToConnecting()).isTrue();
                fixture.consumer.connectionOpened(fixture.newConnection()).get(1, TimeUnit.SECONDS);
            }
            ByteBuf replacement = fixture.deliver(MAX_REDELIVERIES);
            fixture.releaseApplicationMessages();
            assertThat(replacement.refCnt()).isZero();
            List<MessageImpl<byte[]>> replacementCandidates =
                    fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID);
            assertThat(replacementCandidates).isNotSameAs(originalCandidates);

            transaction.commitResult.complete(null);
            commit.get(1, TimeUnit.SECONDS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages().get(ORIGINAL_ID))
                    .as("an old transaction must not remove candidates cached by a later delivery")
                    .isSameAs(replacementCandidates);
            fixture.forwardCachedCandidates(batch ? new int[] {0, 1} : new int[] {0});
        }
    }

    @Test(dataProvider = "messageTypes", timeOut = 30000)
    public void testTxnCommitAfterCloseDoesNotRestoreCandidates(boolean batch) throws Exception {
        try (Fixture fixture = new Fixture(batch)) {
            ByteBuf frame = fixture.deliver(MAX_REDELIVERIES);
            List<MessageId> messageIds = fixture.receiveAndReleaseApplicationMessages();
            assertThat(frame.refCnt()).isZero();
            TransactionControl transaction = fixture.newTransaction();
            CompletableFuture<Void> acknowledgment = fixture.acknowledge(messageIds, transaction, true);
            fixture.completeTransactionAcknowledgments();
            acknowledgment.get(1, TimeUnit.SECONDS);
            CompletableFuture<Void> commit = transaction.transaction.commit();
            fixture.consumer.closeAsync().get(1, TimeUnit.SECONDS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();

            transaction.commitResult.complete(null);
            commit.get(1, TimeUnit.SECONDS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            assertThat(fixture.sends).isEmpty();
        }
    }

    @Test(timeOut = 30000)
    public void testCloseCancelsQueuedDeadLetterProducerRetry() throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(false, (context, builder) -> {
            customizations.incrementAndGet();
            throw new IllegalStateException("Controlled DLQ producer customization failure");
        })) {
            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);
            assertThat(fixture.scheduledTasks).isEmpty();

            // Second attempt hits backoff (failureCount == 1) and is queued on the scheduled executor.
            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(fixture.scheduledTasks).hasSize(1);
            assertThat(customizations.get()).isEqualTo(1);

            CompletableFuture<Void> closeFuture = fixture.consumer.closeAsync();
            assertThat(closeFuture)
                    .as("closing while a DLQ producer retry is queued must complete cleanly without waiting")
                    .isCompletedWithValue(null);
            assertThat(fixture.scheduledFutures.get(0).isCancelled())
                    .as("queued DLQ producer retry timer must be cancelled on close")
                    .isTrue();
            assertThatThrownBy(() -> fixture.consumer.getDeadLetterProducer())
                    .as("cancelling a queued DLQ retry must settle the pending producer future")
                    .isInstanceOf(ExecutionException.class);

            // Even if the queued task raced with cancel and runs after close, it must not invoke the customizer.
            fixture.scheduledTasks.get(0).run();
            assertThat(customizations.get())
                    .as("customizer must not be called again after consumer close")
                    .isEqualTo(1);
        }
    }

    @Test(timeOut = 30000)
    public void testCloseCancelsQueuedRetryLetterProducerRetry() throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(false, null, (context, builder) -> {
            customizations.incrementAndGet();
            throw new IllegalStateException("Controlled RLT producer customization failure");
        }, false, false, true)) {
            ByteBuf frame = fixture.deliver(0);
            Message<byte[]> message = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            CompletableFuture<Void> reconsumeFuture;
            try {
                // doReconsumeLater initializes RLT producer twice: attempt 1 fails synchronously (failureCount -> 1),
                // attempt 2 schedules a backed-off retry on the scheduled executor.
                reconsumeFuture = fixture.consumer.reconsumeLaterAsync(message, 1, TimeUnit.SECONDS);
            } finally {
                message.release();
            }
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);
            assertThat(fixture.scheduledTasks).hasSize(1);
            assertThat(reconsumeFuture).isNotDone();

            CompletableFuture<Void> closeFuture = fixture.consumer.closeAsync();
            assertThat(closeFuture)
                    .as("closing while an RLT producer retry is queued must complete cleanly without waiting")
                    .isCompletedWithValue(null);
            assertThat(fixture.scheduledFutures.get(0).isCancelled())
                    .as("queued RLT producer retry timer must be cancelled on close")
                    .isTrue();
            assertThat(reconsumeFuture)
                    .as("cancelling a queued RLT retry must settle callers awaiting it")
                    .isCompletedExceptionally();

            // Even if the queued task raced with cancel and runs after close, it must not invoke the customizer.
            fixture.scheduledTasks.get(0).run();
            assertThat(customizations.get())
                    .as("customizer must not be called again after consumer close")
                    .isEqualTo(1);
        }
    }

    @Test(timeOut = 30000)
    public void testCloseAwaitsInFlightDeadLetterProducerCreationAndClosesProducer() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            CompletableFuture<Producer<byte[]>> pendingCreation = new CompletableFuture<>();
            fixture.pendingProducerCreation = pendingCreation;

            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(fixture.sends).isEmpty();

            CompletableFuture<Void> closeFuture = fixture.consumer.closeAsync();
            assertThat(closeFuture)
                    .as("close must keep awaiting an already in-flight producer creation")
                    .isNotDone();

            pendingCreation.complete(fixture.producer);
            closeFuture.get(1, TimeUnit.SECONDS);
            verify(fixture.producer).closeAsync();
        }
    }

    @Test(timeOut = 30000)
    public void testCloseAwaitsInFlightBackedOffDeadLetterProducerCreationAndClosesProducer() throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(false, (context, builder) -> {
            if (customizations.incrementAndGet() == 1) {
                throw new IllegalStateException("Controlled initial DLQ producer customization failure");
            }
        })) {
            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);

            // Second attempt is scheduled with backoff.
            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(fixture.scheduledTasks).hasSize(1);

            // Start the backed-off attempt so createAsync() is in flight before close() begins.
            CompletableFuture<Producer<byte[]>> pendingCreation = new CompletableFuture<>();
            fixture.pendingProducerCreation = pendingCreation;
            fixture.runScheduledTask(0);
            assertThat(customizations.get()).isEqualTo(2);

            CompletableFuture<Void> closeFuture = fixture.consumer.closeAsync();
            assertThat(closeFuture)
                    .as("close must keep awaiting a backed-off attempt whose creation is already in flight")
                    .isNotDone();
            assertThat(fixture.scheduledFutures.get(0).isCancelled()).isFalse();

            pendingCreation.complete(fixture.producer);
            closeFuture.get(1, TimeUnit.SECONDS);
            verify(fixture.producer).closeAsync();
        }
    }

    @Test(timeOut = 30000)
    public void testCloseAwaitsRunningBackedOffCustomizerWithRealScheduler() throws Exception {
        ScheduledExecutorService realScheduler = Executors.newSingleThreadScheduledExecutor();
        AtomicInteger customizations = new AtomicInteger();
        CountDownLatch customizerEntered = new CountDownLatch(1);
        CountDownLatch releaseCustomizer = new CountDownLatch(1);
        try (Fixture fixture = new Fixture(false, (context, builder) -> {
            if (customizations.incrementAndGet() == 1) {
                throw new IllegalStateException("Controlled initial DLQ producer customization failure");
            }
            customizerEntered.countDown();
            try {
                assertThat(releaseCustomizer.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }, null, false, false, false, realScheduler, null)) {
            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);

            // Second attempt is scheduled on the real JDK ScheduledExecutorService.
            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(customizerEntered.await(5, TimeUnit.SECONDS))
                    .as("backed-off retry must enter customizer on the real scheduler")
                    .isTrue();

            // Close while the scheduled runnable is actively executing inside customizer.
            // JDK FutureTask.cancel(false) still returns true here; close must NOT treat it as cancelled.
            CompletableFuture<Void> closeFuture = fixture.consumer.closeAsync();
            assertThat(closeFuture)
                    .as("close must keep awaiting a backed-off retry already executing inside customizer")
                    .isNotDone();

            releaseCustomizer.countDown();
            closeFuture.get(5, TimeUnit.SECONDS);
            verify(fixture.producer).closeAsync();
            // Wait for any trailing DLQ forwarding continuation on the scheduler before Fixture.close().
            realScheduler.submit(() -> { }).get(5, TimeUnit.SECONDS);
        } finally {
            releaseCustomizer.countDown();
            realScheduler.shutdownNow();
        }
    }

    @Test(timeOut = 30000)
    public void testCloseDuringInitialDeadLetterProducerPublicationClosesCreatedProducer() throws Exception {
        AtomicReference<Fixture> fixtureRef = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> closeFutureRef = new AtomicReference<>();
        try (Fixture fixture = new Fixture(false, (context, builder) -> {
            // Overlap closeAsync() with initial producer creation before initDeadLetterProducerIfNeeded() returns.
            closeFutureRef.set(fixtureRef.get().consumer.closeAsync());
        })) {
            fixtureRef.set(fixture);
            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(closeFutureRef.get()).isNotNull();
            closeFutureRef.get().get(1, TimeUnit.SECONDS);
            verify(fixture.producer).closeAsync();
        }
    }

    @Test(timeOut = 30000)
    public void testCloseDuringBackoffRetrySchedulingSettlesFutureAndCancelsTimer() throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        AtomicReference<CompletableFuture<Void>> closeFutureRef = new AtomicReference<>();
        try (Fixture fixture = new Fixture(false, (context, builder) -> {
            customizations.incrementAndGet();
            throw new IllegalStateException("Controlled DLQ producer customization failure");
        })) {
            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);

            fixture.onSchedule = () -> closeFutureRef.set(fixture.consumer.closeAsync());
            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));

            assertThat(closeFutureRef.get()).isNotNull();
            assertThat(closeFutureRef.get())
                    .as("close overlapping with backoff scheduling must complete cleanly without waiting")
                    .isCompletedWithValue(null);
            assertThat(fixture.scheduledFutures).hasSize(1);
            assertThat(fixture.scheduledFutures.get(0).isCancelled())
                    .as("scheduled retry timer must be cancelled when close overlaps scheduling")
                    .isTrue();
            assertThatThrownBy(() -> fixture.consumer.getDeadLetterProducer())
                    .as("overlapping close must settle the newly created producer future")
                    .isInstanceOf(ExecutionException.class);

            fixture.scheduledTasks.get(0).run();
            assertThat(customizations.get()).isEqualTo(1);
        }
    }

    @Test(timeOut = 30000)
    public void testUnsubscribeCancelsQueuedDeadLetterProducerRetry() throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(false, (context, builder) -> {
            customizations.incrementAndGet();
            throw new IllegalStateException("Controlled DLQ producer customization failure");
        })) {
            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);

            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(fixture.scheduledTasks).hasSize(1);
            assertThat(customizations.get()).isEqualTo(1);

            fixture.consumer.unsubscribeAsync(false).get(1, TimeUnit.SECONDS);
            assertThat(fixture.scheduledFutures.get(0).isCancelled())
                    .as("queued DLQ retry timer must be cancelled on successful unsubscribe")
                    .isTrue();
            assertThatThrownBy(() -> fixture.consumer.getDeadLetterProducer())
                    .as("successful unsubscribe must settle the queued DLQ producer future")
                    .isInstanceOf(ExecutionException.class);

            // Even if the timer runnable fires after unsubscribe, it must not invoke the customizer.
            fixture.scheduledTasks.get(0).run();
            assertThat(customizations.get())
                    .as("customizer must not be called again after unsubscribe")
                    .isEqualTo(1);
            assertThat(fixture.sends).isEmpty();
        }
    }

    @Test(timeOut = 30000)
    public void testRejectedUnsubscribeAllowsSubsequentDeadLetterProducerCreation() throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(false, (context, builder) -> {
            if (customizations.incrementAndGet() == 1) {
                throw new IllegalStateException("Controlled initial DLQ producer customization failure");
            }
        })) {
            ByteBuf frame = fixture.deliver();
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);

            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(fixture.scheduledTasks).hasSize(1);

            CompletableFuture<ProducerResponse> unsubscribeResponse = new CompletableFuture<>();
            fixture.unsubscribeResponse = unsubscribeResponse;
            CompletableFuture<Void> unsubscribeFuture = fixture.consumer.unsubscribeAsync(false);
            assertThat(unsubscribeFuture).isNotDone();

            // Timer fires while unsubscribe is still in flight (State.Closing): must not start creation.
            fixture.scheduledTasks.get(0).run();
            assertThat(customizations.get()).isEqualTo(1);

            // Broker rejects unsubscribe -> consumer reverts to Ready and producer creation stays enabled.
            unsubscribeResponse.completeExceptionally(
                    new PulsarClientException.BrokerMetadataException("Unsubscribe rejected"));
            assertThatThrownBy(() -> unsubscribeFuture.get(1, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.class);

            // Subsequent retry creates the DLQ producer and forwards the message normally.
            fixture.consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(fixture.scheduledTasks).hasSize(2);
            fixture.runScheduledTask(1);
            assertThat(customizations.get()).isEqualTo(2);
            assertThat(fixture.sends).hasSize(1);
            fixture.completeSend(0, SendCompletion.SUCCESS);
            assertThat(fixture.consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
        }
    }

    @Test(timeOut = 30000)
    public void testRetryLetterTimerFiringDuringUnsubscribeDoesNotCloseChannel() throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(false, null, (context, builder) -> {
            customizations.incrementAndGet();
            throw new IllegalStateException("Controlled RLT producer customization failure");
        }, false, false, true)) {
            ByteBuf frame = fixture.deliver(0);
            Message<byte[]> message = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            CompletableFuture<Void> reconsumeFuture;
            try {
                reconsumeFuture = fixture.consumer.reconsumeLaterAsync(message, 1, TimeUnit.SECONDS);
            } finally {
                message.release();
            }
            assertThat(frame.refCnt()).isZero();
            assertThat(customizations.get()).isEqualTo(1);
            assertThat(fixture.scheduledTasks).hasSize(1);
            assertThat(reconsumeFuture).isNotDone();

            ClientCnx cnx = fixture.consumer.getClientCnx();
            CompletableFuture<ProducerResponse> unsubscribeResponse = new CompletableFuture<>();
            fixture.unsubscribeResponse = unsubscribeResponse;
            CompletableFuture<Void> unsubscribeFuture = fixture.consumer.unsubscribeAsync(false);
            assertThat(unsubscribeFuture).isNotDone();

            // RLT backoff timer fires while unsubscribe is still pending (State.Closing).
            fixture.scheduledTasks.get(0).run();
            assertThat(customizations.get()).isEqualTo(1);
            assertThat(reconsumeFuture).isCompletedExceptionally();
            verify(cnx.ctx(), never()).close();

            // Unsubscribe completes cleanly over the still-open broker channel.
            unsubscribeResponse.complete(null);
            unsubscribeFuture.get(1, TimeUnit.SECONDS);
            verify(cnx.ctx(), never()).close();
        }
    }

    @Test(timeOut = 30000)
    public void testRetryLetterCustomizerAlreadyClosedExceptionStillRedeliversOnOpenConsumer() throws Exception {
        AtomicInteger customizations = new AtomicInteger();
        try (Fixture fixture = new Fixture(false, null, (context, builder) -> {
            if (customizations.incrementAndGet() <= 2) {
                throw new CompletionException(
                        new PulsarClientException.AlreadyClosedException("External dependency closed"));
            }
        }, false, false, true)) {
            ByteBuf frame = fixture.deliver(0);
            Message<byte[]> message = fixture.consumer.receive(1, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            try {
                // Attempt 1 fails synchronously (failureCount -> 1); attempt 2 is queued on backoff timer.
                CompletableFuture<Void> failedReconsume =
                        fixture.consumer.reconsumeLaterAsync(message, 1, TimeUnit.SECONDS);
                assertThat(customizations.get()).isEqualTo(1);
                assertThat(fixture.scheduledTasks).hasSize(1);

                // Backed-off attempt 2 also throws wrapped AlreadyClosedException on an open Ready consumer.
                fixture.runScheduledTask(0);
                assertThat(customizations.get()).isEqualTo(2);
                assertThatThrownBy(() -> failedReconsume.get(1, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
                assertThat(fixture.redeliveries)
                        .as("customizer AlreadyClosedException on an open consumer must still trigger redelivery")
                        .isEqualTo(1);

                // Once the dependency recovers, the next backed-off retry succeeds and acknowledges the message.
                CompletableFuture<Void> recoveredReconsume =
                        fixture.consumer.reconsumeLaterAsync(message, 1, TimeUnit.SECONDS);
                assertThat(fixture.scheduledTasks).hasSize(2);
                fixture.runScheduledTask(1);
                assertThat(customizations.get()).isEqualTo(3);
                assertThat(fixture.sends).hasSize(1);
                fixture.completeSend(0, SendCompletion.SUCCESS);
                recoveredReconsume.get(1, TimeUnit.SECONDS);
                assertThat(fixture.acknowledgments).hasSize(1);
            } finally {
                message.release();
            }
            assertThat(frame.refCnt()).isZero();
        }
    }

    private static final class TransactionControl {
        private final TransactionImpl transaction;
        private CompletableFuture<Void> commitResult = new CompletableFuture<>();
        private final CompletableFuture<Void> abortResult = new CompletableFuture<>();
        private int commitRequests;
        private int abortRequests;

        private TransactionControl(TransactionImpl transaction) {
            this.transaction = transaction;
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final ExecutorService executor = MoreExecutors.newDirectExecutorService();
        private final List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        private final List<TypedMessageBuilder<byte[]>> sentMessages = new ArrayList<>();
        private final List<ByteBuf> frames = new ArrayList<>();
        private final List<Runnable> scheduledTasks = new ArrayList<>();
        private final List<ScheduledFuture<?>> scheduledFutures = new ArrayList<>();
        private final List<AtomicBoolean> scheduledTaskStarted = new ArrayList<>();
        private final List<Runnable> notifications = new ArrayList<>();
        private final List<BaseCommand> acknowledgments = new ArrayList<>();
        private final List<CompletableFuture<Void>> transactionAcknowledgments = new ArrayList<>();
        private final PulsarClientImpl client = mock(PulsarClientImpl.class);
        private final TransactionCoordinatorClientImpl coordinator = mock(TransactionCoordinatorClientImpl.class);
        private final Producer<byte[]> producer;
        private final ConsumerImpl<byte[]> consumer;
        private final boolean batch;
        private boolean queueNotifications;
        private RejectedExecutionException notificationRejection;
        private int notificationsBeforeRejection;
        private Throwable messageCreationFailure;
        private CompletableFuture<Producer<byte[]>> pendingProducerCreation;
        private CompletableFuture<ProducerResponse> unsubscribeResponse;
        private Runnable onSchedule;
        private Runnable onTimeout;
        private Timeout lastTimeout;
        private int redeliveries;
        private final List<Long> sourceEntries;
        private final List<List<MessageIdData>> writtenEntries = new ArrayList<>();
        private long nextTransactionId;

        private Fixture(ChunkTimeout timeout, boolean groupAcknowledgments) throws Exception {
            this(timeout, groupAcknowledgments, false);
        }

        private Fixture(ChunkTimeout timeout, boolean groupAcknowledgments, boolean retryEnable) throws Exception {
            this(false, null, null, false, groupAcknowledgments, retryEnable, null, timeout);
        }

        private Fixture(boolean batch) throws Exception {
            this(batch, null, false);
        }

        private Fixture(boolean batch, boolean groupAcknowledgments) throws Exception {
            this(batch, null, false, groupAcknowledgments);
        }

        private Fixture(boolean batch, DeadLetterProducerBuilderCustomizer customizer) throws Exception {
            this(batch, customizer, false);
        }

        private Fixture(boolean batch, DeadLetterProducerBuilderCustomizer customizer, boolean failProducerCreation)
                throws Exception {
            this(batch, customizer, failProducerCreation, false);
        }

        private Fixture(boolean batch, DeadLetterProducerBuilderCustomizer customizer, boolean failProducerCreation,
                        boolean groupAcknowledgments) throws Exception {
            this(batch, customizer, null, failProducerCreation, groupAcknowledgments, false);
        }

        private Fixture(boolean batch, DeadLetterProducerBuilderCustomizer customizer,
                        DeadLetterProducerBuilderCustomizer retryCustomizer, boolean failProducerCreation,
                        boolean groupAcknowledgments, boolean retryEnable) throws Exception {
            this(batch, customizer, retryCustomizer, failProducerCreation, groupAcknowledgments, retryEnable,
                    null, null);
        }

        @SuppressWarnings("unchecked")
        private Fixture(boolean batch, DeadLetterProducerBuilderCustomizer customizer,
                        DeadLetterProducerBuilderCustomizer retryCustomizer, boolean failProducerCreation,
                        boolean groupAcknowledgments, boolean retryEnable,
                        ScheduledExecutorService customScheduledExecutor, ChunkTimeout timeoutMode) throws Exception {
            // Other messages can be interleaved with the chunks.
            this.sourceEntries = timeoutMode == null ? List.of(1L) : new ArrayList<>(List.of(1L, 3L, 5L));
            this.batch = batch;
            ClientConfigurationData clientConf = new ClientConfigurationData();
            clientConf.setStatsIntervalSeconds(0);
            clientConf.setEnableTransaction(true);
            when(client.getConfiguration()).thenReturn(clientConf);
            when(client.getTransactionCoordinatorClient()).thenReturn(coordinator);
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
            when(coordinator.addSubscriptionToTxnAsync(any(TxnID.class), anyString(), anyString()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            when(client.getCnxPool()).thenReturn(mock(ConnectionPool.class));
            EventLoopGroup eventLoopGroup = mock(EventLoopGroup.class);
            EventLoop eventLoop = mock(EventLoop.class);
            when(eventLoopGroup.next()).thenReturn(eventLoop);
            when(client.eventLoopGroup()).thenReturn(eventLoopGroup);
            when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
            ExecutorService internalExecutor = mock(ExecutorService.class);
            doAnswer(invocation -> {
                Runnable notification = invocation.getArgument(0);
                if (notificationRejection != null && notificationsBeforeRejection-- == 0) {
                    throw notificationRejection;
                }
                if (queueNotifications) {
                    notifications.add(notification);
                } else {
                    executor.execute(notification);
                }
                return null;
            }).when(internalExecutor).execute(any(Runnable.class));
            when(client.getInternalExecutorService()).thenReturn(internalExecutor);
            when(client.getConnection(anyString(), anyInt())).thenReturn(new CompletableFuture<>());
            ScheduledExecutorProvider scheduled = mock(ScheduledExecutorProvider.class);
            when(client.getScheduledExecutorProvider()).thenReturn(scheduled);
            if (customScheduledExecutor != null) {
                when(scheduled.getExecutor(any(Object.class))).thenReturn(customScheduledExecutor);
            } else {
                ScheduledExecutorService scheduledExecutor = mock(ScheduledExecutorService.class);
                when(scheduled.getExecutor(any(Object.class))).thenReturn(scheduledExecutor);
                when(scheduledExecutor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
                        .thenAnswer(invocation -> {
                            scheduledTasks.add(invocation.getArgument(0));
                            AtomicBoolean started = new AtomicBoolean();
                            scheduledTaskStarted.add(started);
                            ScheduledFuture<?> future = mock(ScheduledFuture.class);
                            AtomicBoolean cancelled = new AtomicBoolean();
                            when(future.cancel(anyBoolean())).thenAnswer(cancelInvocation ->
                                    !started.get() && cancelled.compareAndSet(false, true));
                            when(future.isCancelled()).thenAnswer(isCancelledInvocation -> cancelled.get());
                            scheduledFutures.add(future);
                            if (onSchedule != null) {
                                Runnable callback = onSchedule;
                                onSchedule = null;
                                callback.run();
                            }
                            return future;
                        });
            }
            AtomicLong requests = new AtomicLong();
            when(client.newRequestId()).thenAnswer(invocation -> requests.incrementAndGet());
            ExecutorProvider external = mock(ExecutorProvider.class);
            when(external.getExecutor()).thenReturn(executor);

            producer = mock(Producer.class);
            ProducerBuilderImpl<byte[]> producerBuilder = mock(ProducerBuilderImpl.class, RETURNS_SELF);
            doReturn(producerBuilder).when(client).newProducer(any(Schema.class));
            when(producerBuilder.createAsync()).thenAnswer(invocation -> {
                if (pendingProducerCreation != null) {
                    return pendingProducerCreation;
                }
                return failProducerCreation
                        ? CompletableFuture.failedFuture(
                                new IllegalStateException("Controlled DLQ producer creation failure"))
                        : CompletableFuture.completedFuture(producer);
            });
            when(producer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
            when(producer.newMessage(any(Schema.class))).thenAnswer(invocation -> {
                if (sends.size() == 1 && messageCreationFailure != null) {
                    throw messageCreationFailure;
                }
                TypedMessageBuilder<byte[]> builder = mock(TypedMessageBuilder.class, RETURNS_SELF);
                CompletableFuture<MessageId> send = new CompletableFuture<>();
                when(builder.sendAsync()).thenAnswer(sendInvocation -> {
                    sends.add(send);
                    sentMessages.add(builder);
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
            if (timeoutMode != null) {
                conf.setExpireTimeOfIncompleteChunkedMessageMillis(0);
                conf.setAckTimeoutMillis(1000);
                conf.setTickDurationMillis(1000);
                conf.setNegativeAckRedeliveryBackoff(count -> 0);
                if (timeoutMode == ChunkTimeout.WITH_BACKOFF) {
                    conf.setAckTimeoutRedeliveryBackoff(count -> 0);
                }
            }
            conf.setRetryEnable(retryEnable);
            DeadLetterPolicy.DeadLetterPolicyBuilder policyBuilder = DeadLetterPolicy.builder()
                    .maxRedeliverCount(MAX_REDELIVERIES)
                    .deadLetterTopic(TOPIC + "-DLQ")
                    .deadLetterProducerBuilderCustomizer(customizer);
            if (retryEnable) {
                policyBuilder.retryLetterTopic(TOPIC + "-RETRY")
                        .retryLetterProducerBuilderCustomizer(retryCustomizer);
            }
            conf.setDeadLetterPolicy(policyBuilder.build());
            ConsumerInterceptors<byte[]> interceptors = timeoutMode != null
                    ? new ConsumerInterceptors<byte[]>(List.of()) {
                        @Override
                        public void onAckTimeoutSend(Consumer<byte[]> target, Set<MessageId> ids) {
                            if (onTimeout != null) {
                                onTimeout.run();
                            }
                        }
                    }
                    : null;
            consumer = ConsumerImpl.newConsumerImpl(client, TOPIC, conf, external, -1,
                    false, new CompletableFuture<>(), null, Schema.BYTES,
                    interceptors, true);
            consumer.connectionOpened(newConnection()).get(1, TimeUnit.SECONDS);
        }

        private Fixture withPayloadProcessor(MessagePayloadProcessor payloadProcessor) {
            consumer.conf.setPayloadProcessor(payloadProcessor);
            return this;
        }

        private void runScheduledTask(int index) {
            scheduledTaskStarted.get(index).set(true);
            scheduledTasks.get(index).run();
        }

        private void runNotifications() {
            notificationRejection = null;
            queueNotifications = false;
            List<Runnable> queued = List.copyOf(notifications);
            notifications.clear();
            queued.forEach(Runnable::run);
        }

        private List<MessageId> receiveAndReleaseApplicationMessages() throws Exception {
            List<MessageId> messageIds = new ArrayList<>();
            for (int index = 0; index < (batch ? 2 : 1); index++) {
                Message<byte[]> message = consumer.receive(1, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                try {
                    messageIds.add(message.getMessageId());
                } finally {
                    message.release();
                }
            }
            return messageIds;
        }

        private void releaseApplicationMessages() throws Exception {
            receiveAndReleaseApplicationMessages();
        }

        private TransactionControl newTransaction() throws Exception {
            TxnID txnId = new TxnID(7, ++nextTransactionId);
            when(coordinator.newTransactionAsync(anyLong(), any(TimeUnit.class)))
                    .thenReturn(CompletableFuture.completedFuture(txnId));
            TransactionImpl transaction = (TransactionImpl) new TransactionBuilderImpl(client, coordinator)
                    .build().get(1, TimeUnit.SECONDS);
            TransactionControl control = new TransactionControl(transaction);
            when(coordinator.commitAsync(txnId)).thenAnswer(invocation -> {
                control.commitRequests++;
                return control.commitResult;
            });
            when(coordinator.abortAsync(txnId)).thenAnswer(invocation -> {
                control.abortRequests++;
                return control.abortResult;
            });
            return control;
        }

        private CompletableFuture<Void> acknowledge(List<MessageId> messageIds, TransactionControl transaction,
                                                     boolean list) {
            if (list) {
                return consumer.acknowledgeAsync(messageIds, transaction.transaction);
            }
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (MessageId messageId : messageIds) {
                futures.add(consumer.acknowledgeAsync(messageId, transaction.transaction));
            }
            return CompletableFuture.allOf(futures.toArray(CompletableFuture<?>[]::new));
        }

        private void completeTransactionAcknowledgments() {
            transactionAcknowledgments.forEach(acknowledgment -> acknowledgment.complete(null));
        }

        private void forwardCachedCandidates(int... batchIndexes) {
            consumer.redeliverUnacknowledgedMessages(Set.of(ORIGINAL_ID));
            assertThat(sends).as("DLQ forwarding includes exactly the uncommitted members")
                    .hasSize(batchIndexes.length);
            assertSentMetadata(batchIndexes);
            for (int index = 0; index < sends.size(); index++) {
                completeSend(index, SendCompletion.SUCCESS);
            }
            assertThat(consumer.getPossibleSendToDeadLetterTopicMessages()).isEmpty();
        }

        private void completeSend(int index, SendCompletion completion) {
            switch (completion) {
                case SUCCESS -> sends.get(index).complete(new MessageIdImpl(9, index, -1));
                case FAILURE -> sends.get(index)
                        .completeExceptionally(new IllegalStateException("Controlled DLQ send failure"));
                case CANCELLATION -> sends.get(index).cancel(false);
            }
        }

        private void assertLastAcknowledgmentCoversEntry() {
            BaseCommand acknowledgment = acknowledgments.get(acknowledgments.size() - 1);
            assertThat(acknowledgment.getAck().getMessageIdAt(0).getAckSetsCount())
                    .as("DLQ completes the whole source entry, including a batch-index redelivery request")
                    .isZero();
        }

        private MessageId receiveChunk() throws Exception {
            return receiveAndReleaseApplicationMessages().get(0);
        }

        private void assertNewDeliveryCanBeAcknowledged(MessageId original) throws Exception {
            assertThat(sends).isEmpty();
            assertThat(writtenEntries).isEmpty();
            MessageId redelivery = receiveChunk();
            assertThat(redelivery).isEqualTo(original).isNotSameAs(original);
            consumer.acknowledgeAsync(redelivery).get(1, TimeUnit.SECONDS);
            assertThat(acknowledgments).hasSize(1);
        }

        private void nack(MessageId id) throws Exception {
            consumer.negativeAcknowledge(id);
            lastTimeout.task().run(lastTimeout);
        }

        private void deliverChunks(int redeliveryCount) {
            for (int i = 0; i < sourceEntries.size(); i++) {
                deliver(redeliveryCount, null, i);
            }
        }

        private ByteBuf deliver() {
            return deliver(MAX_REDELIVERIES + 1);
        }

        private ByteBuf deliver(int redeliveryCount) {
            return deliver(redeliveryCount, null);
        }

        private ByteBuf deliver(int redeliveryCount, ClientCnx decodedSourceConnection) {
            return deliver(redeliveryCount, decodedSourceConnection, 0);
        }

        private ByteBuf deliver(int redeliveryCount, ClientCnx decodedSourceConnection, int chunkIndex) {
            MessageMetadata metadata = new MessageMetadata().setProducerName("dlq-processing-producer")
                    .setSequenceId(1).setPublishTime(1).setPartitionKey("key-0")
                    .setOrderingKey(new byte[] {0}).setEventTime(10);
            if (sourceEntries.size() > 1) {
                metadata.setUuid("chunked").setChunkId(chunkIndex).setNumChunksFromMsg(sourceEntries.size())
                        .setTotalChunkMsgSize(PAYLOAD.length * sourceEntries.size());
            }
            metadata.addProperty().setKey("application-property").setValue("value-0");
            ByteBuf payload = Unpooled.buffer();
            ByteBuf encoded = null;
            ByteBuf frame = null;
            try {
                if (batch) {
                    metadata.setNumMessagesInBatch(2);
                    for (int index = 0; index < 2; index++) {
                        ByteBuf singlePayload = Unpooled.wrappedBuffer(PAYLOAD);
                        try {
                            SingleMessageMetadata singleMetadata = new SingleMessageMetadata()
                                    .setPartitionKey(index == 0 ? "key-0"
                                            : Base64.getEncoder().encodeToString(new byte[] {1}))
                                    .setPartitionKeyB64Encoded(index != 0).setOrderingKey(new byte[] {(byte) index})
                                    .setEventTime(10 + index);
                            singleMetadata.addProperty().setKey("application-property").setValue("value-" + index);
                            Commands.serializeSingleMessageInBatchWithPayload(singleMetadata, singlePayload, payload);
                        } finally {
                            singlePayload.release();
                        }
                    }
                } else {
                    payload.writeBytes(PAYLOAD);
                }
                encoded = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
                // Keep no observation retain: after delivery only real MessageImpl owners keep this frame alive.
                frame = Unpooled.directBuffer(encoded.readableBytes())
                        .writeBytes(encoded, encoded.readerIndex(), encoded.readableBytes());
                frames.add(frame);
                CommandMessage command = new CommandMessage().setConsumerId(consumer.consumerId)
                        .setRedeliveryCount(redeliveryCount).setConsumerEpoch(consumer.getConsumerEpoch());
                command.setMessageId().setLedgerId(1).setEntryId(sourceEntries.get(chunkIndex));
                if (decodedSourceConnection == null || !batch) {
                    consumer.messageReceived(command, frame,
                            decodedSourceConnection == null ? consumer.getClientCnx() : decodedSourceConnection);
                } else {
                    MessageMetadata decodedMetadata = Commands.parseMessageMetadata(frame);
                    consumer.receiveIndividualMessagesFromBatch(null, decodedMetadata, redeliveryCount, null,
                            frame, command.getMessageId(), decodedSourceConnection, Commands.DEFAULT_CONSUMER_EPOCH,
                            false);
                }
                return frame;
            } finally {
                if (frame != null) {
                    frame.release();
                }
                if (encoded != null) {
                    encoded.release();
                }
                payload.release();
            }
        }

        private void assertSentMetadata(int... batchIndexes) {
            assertThat(sentMessages).hasSize(batchIndexes.length);
            for (int index = 0; index < sentMessages.size(); index++) {
                int batchIndex = batchIndexes[index];
                TypedMessageBuilder<byte[]> builder = sentMessages.get(index);
                verify(builder).value(PAYLOAD);
                verify(builder).properties(argThat(properties ->
                        ("value-" + batchIndex).equals(properties.get("application-property"))));
                if (batchIndex == 0) {
                    verify(builder).key("key-0");
                } else {
                    verify(builder).keyBytes(new byte[] {1});
                }
                verify(builder).orderingKey(new byte[] {(byte) batchIndex});
                verify(builder).eventTime(10 + batchIndex);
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
                assertThat(command.getType()).isIn(
                        BaseCommand.Type.SUBSCRIBE, BaseCommand.Type.CLOSE_CONSUMER, BaseCommand.Type.UNSUBSCRIBE);
                if (command.getType() == BaseCommand.Type.UNSUBSCRIBE && unsubscribeResponse != null) {
                    return unsubscribeResponse;
                }
                return CompletableFuture.<ProducerResponse>completedFuture(null);
            });
            when(connection.newAckForReceipt(any(ByteBuf.class), anyLong())).thenAnswer(invocation -> {
                BaseCommand command = decodeAndRelease(invocation.getArgument(0));
                assertThat(command.getType()).isEqualTo(BaseCommand.Type.ACK);
                CompletableFuture<Void> acknowledgment = new CompletableFuture<>();
                transactionAcknowledgments.add(acknowledgment);
                return acknowledgment;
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
                runNotifications();
                for (CompletableFuture<MessageId> send : sends) {
                    send.complete(new MessageIdImpl(9, 1, -1));
                }
                CompletableFuture<Void> close = consumer.closeAsync();
                close.handle((ignored, exception) -> null).get(1, TimeUnit.SECONDS);
                writtenEntries.forEach(this::assertEntries);
            } finally {
                executor.shutdownNow();
                // Assertions run before cleanup. Release leaked frames when running against an unpatched consumer.
                for (ByteBuf frame : frames) {
                    if (frame.refCnt() > 0) {
                        frame.release(frame.refCnt());
                    }
                }
            }
        }
    }
}
