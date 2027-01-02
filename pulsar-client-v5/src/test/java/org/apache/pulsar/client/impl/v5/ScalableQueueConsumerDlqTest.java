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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.util.Timer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.ProducerBuilder;
import org.apache.pulsar.client.api.v5.PulsarClientException.MemoryBufferIsFullException;
import org.apache.pulsar.client.api.v5.async.AsyncMessageBuilder;
import org.apache.pulsar.client.api.v5.async.AsyncProducer;
import org.apache.pulsar.client.api.v5.config.DeadLetterPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MemoryLimitController;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests dead-letter forwarding by {@code ScalableQueueConsumer}.
 */
public class ScalableQueueConsumerDlqTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/dlq-test");

    /** Futures the segment consumer hands back, one per {@code receiveAsync()} call. */
    private final Deque<CompletableFuture<Message<byte[]>>> receiveFutures = new ArrayDeque<>();
    /** Message ids the segment consumer acked, recorded by the test. */
    private final List<MessageId> ackedMessageIds = Collections.synchronizedList(new ArrayList<>());

    private ExecutorService externalExecutor;
    private PulsarClientImpl v4;
    private PulsarClientV5 client;

    @BeforeMethod
    public void setup() {
        receiveFutures.clear();
        ackedMessageIds.clear();
        externalExecutor = MoreExecutors.newDirectExecutorService();
        v4 = mock(PulsarClientImpl.class);
        client = mock(PulsarClientV5.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        ScheduledExecutorProvider scheduledProvider = mock(ScheduledExecutorProvider.class);
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(client.v4Client()).thenReturn(v4);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(externalExecutor);
        when(v4.timer()).thenReturn(mock(Timer.class));
        when(v4.getScheduledExecutorProvider()).thenReturn(scheduledProvider);
        when(scheduledProvider.getExecutor()).thenReturn(scheduler);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        externalExecutor.shutdown();
    }

    @Test
    public void retriesDlqForwardingAfterTransientFailures() throws Exception {
        // The DLQ producer builder: the first creation attempt fails (transient), a later attempt
        // succeeds and yields a producer that can forward to the dead-letter topic.
        @SuppressWarnings("unchecked")
        ProducerBuilder<byte[]> builder = mock(ProducerBuilder.class);
        when(builder.topic(anyString())).thenReturn(builder);
        when(builder.blockIfQueueFull(anyBoolean())).thenReturn(builder);
        CompletableFuture<Producer<byte[]>> creationFails =
                CompletableFuture.failedFuture(new RuntimeException("transient lookup timeout"));

        @SuppressWarnings("unchecked")
        Producer<byte[]> dlqProducer = mock(Producer.class);
        CompletableFuture<Producer<byte[]>> creationSucceeds = CompletableFuture.completedFuture(dlqProducer);
        when(builder.createAsync()).thenReturn(creationFails, creationSucceeds);
        doReturn(builder).when(client).newProducer(any(Schema.class));

        // The DLQ producer's send chain: async().newMessage().value(..).properties(..).send().
        @SuppressWarnings("unchecked")
        AsyncProducer<byte[]> asyncProducer = mock(AsyncProducer.class);
        when(dlqProducer.async()).thenReturn(asyncProducer);
        when(asyncProducer.close()).thenReturn(CompletableFuture.completedFuture(null));
        @SuppressWarnings("unchecked")
        AsyncMessageBuilder<byte[]> msgBuilder = mock(AsyncMessageBuilder.class);
        when(asyncProducer.newMessage()).thenReturn(msgBuilder);
        when(msgBuilder.value(any())).thenReturn(msgBuilder);
        when(msgBuilder.key(anyString())).thenReturn(msgBuilder);
        when(msgBuilder.eventTime(any(Instant.class))).thenReturn(msgBuilder);
        when(msgBuilder.properties(any())).thenReturn(msgBuilder);
        when(msgBuilder.send()).thenReturn(CompletableFuture.failedFuture(new MemoryBufferIsFullException("full")))
                .thenReturn(CompletableFuture.completedFuture(null));

        MessageId msgId = mock(MessageId.class);
        Message<byte[]> first = redeliveredMessage("payload", 1, msgId);
        Message<byte[]> second = redeliveredMessage("payload", 2, msgId);
        Message<byte[]> third = redeliveredMessage("payload", 3, msgId);

        CompletableFuture<Message<byte[]>> firstReceive = new CompletableFuture<>();
        CompletableFuture<Message<byte[]>> secondReceive = new CompletableFuture<>();
        CompletableFuture<Message<byte[]>> thirdReceive = new CompletableFuture<>();
        receiveFutures.add(firstReceive);
        receiveFutures.add(secondReceive);
        receiveFutures.add(thirdReceive);

        @SuppressWarnings("unchecked")
        Consumer<byte[]> segmentConsumer = mock(Consumer.class);
        ScalableQueueConsumer<byte[]> consumer = newConsumer(segmentConsumer, ConsumerCryptoFailureAction.FAIL);
        try {
            // Producer creation fails. Without a processing timeout, only a nack requests redelivery.
            firstReceive.complete(first);
            verify(segmentConsumer).negativeAcknowledge(first);
            assertTrue(ackedMessageIds.isEmpty());

            // Producer creation succeeds, but the send hits the client memory limit.
            secondReceive.complete(second);
            verify(msgBuilder).send();
            verify(segmentConsumer).negativeAcknowledge(second);
            assertTrue(ackedMessageIds.isEmpty());

            thirdReceive.complete(third);
            verify(msgBuilder, times(2)).send();
            verify(segmentConsumer, never()).negativeAcknowledge(third);
            assertEquals(ackedMessageIds, List.of(msgId));
        } finally {
            consumer.close();
        }
    }

    @DataProvider
    public static Object[][] encryptedDeliveries() {
        return new Object[][] {{true, 2}, {true, null}, {false, 2}};
    }

    @Test(dataProvider = "encryptedDeliveries")
    @SuppressWarnings("unchecked")
    public void forwardsEncryptionMetadataOnlyForCiphertext(boolean encrypted, Integer batchSize) throws Exception {
        var context = new EncryptionContext();
        context.setEncrypted(encrypted);
        context.setKeys(Map.of("key", new EncryptionContext.EncryptionKey(new byte[]{1, 2}, Map.of("version", "3"))));
        context.setParam(new byte[]{4, 5});
        context.setAlgorithm("algorithm");
        context.setCompressionType(CompressionType.LZ4);
        context.setUncompressedMessageSize(123);
        context.setBatchSize(Optional.ofNullable(batchSize));
        var message = redeliveredMessage("payload", 1, MessageId.earliest);
        when(message.getEncryptionCtx()).thenReturn(Optional.of(context));

        // Use the real V5 producer and inspect the message handed to its v4 segment producer.
        when(v4.getInternalExecutorService()).thenReturn(externalExecutor);
        when(v4.getMemoryLimitController()).thenReturn(new MemoryLimitController(0));
        var builder = spy(new ProducerBuilderV5<>(client, Schema.bytes()).sendTimeout(Duration.ZERO));
        doReturn(builder).when(client).newProducer(any(Schema.class));
        DagWatchClient watch = mock(DagWatchClient.class);
        when(watch.topicName()).thenReturn(TopicName.get("topic://public/default/dlq-test-DLQ"));
        doAnswer(__ -> CompletableFuture.completedFuture(new ScalableTopicProducer<>(
                client, Schema.bytes(), builder.getConfForTesting(), watch, layout(0)))).when(builder).createAsync();
        org.apache.pulsar.client.api.Producer<byte[]> segment = mock(org.apache.pulsar.client.api.Producer.class);
        var outgoing = spy(new TypedMessageBuilderImpl<>(null, SchemaAdapter.toV4(Schema.bytes())));
        doReturn(CompletableFuture.completedFuture(MessageId.latest)).when(outgoing).sendAsync();
        when(segment.newMessage()).thenReturn(outgoing);
        when(segment.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        doReturn(CompletableFuture.completedFuture(segment)).when(v4).createSegmentProducerAsync(any(), any());

        var receive = new CompletableFuture<Message<byte[]>>();
        receiveFutures.add(receive);
        try (var consumer = newConsumer(mock(Consumer.class), ConsumerCryptoFailureAction.CONSUME)) {
            receive.complete(message);
            verify(outgoing).sendAsync();
            assertThat(ackedMessageIds).containsExactly(message.getMessageId());
            assertThat(outgoing.getMessage().getData()).isEqualTo(message.getData());
            var metadata = outgoing.getMetadataBuilder();
            if (!encrypted) {
                assertThat(metadata.getEncryptionKeysCount()).isZero();
                assertThat(metadata.hasCompression()).isFalse();
                assertThat(metadata.hasNumMessagesInBatch()).isFalse();
                return;
            }
            assertThat(metadata.getEncryptionKeysCount()).as("encrypted data keys on the DLQ entry").isOne();
            var key = metadata.getEncryptionKeyAt(0);
            assertThat(key.getKey()).isEqualTo("key");
            assertThat(key.getValue()).containsExactly(1, 2);
            assertThat(key.getMetadataAt(0).getKey()).isEqualTo("version");
            assertThat(key.getMetadataAt(0).getValue()).isEqualTo("3");
            assertThat(metadata.getEncryptionParam()).isEqualTo(context.getParam());
            assertThat(metadata.getEncryptionAlgo()).isEqualTo(context.getAlgorithm());
            assertThat(metadata.getCompression().name()).isEqualTo(context.getCompressionType().name());
            assertThat(metadata.getUncompressedSize()).isEqualTo(context.getUncompressedMessageSize());
            assertThat(metadata.hasNumMessagesInBatch()).isEqualTo(batchSize != null);
            if (batchSize != null) {
                assertThat(metadata.getNumMessagesInBatch()).isEqualTo(batchSize);
            }
            assertThat(builder.getConfForTesting().isBatchingEnabled()).as("must not re-batch ciphertext").isFalse();
        }
    }

    private ScalableQueueConsumer<byte[]> newConsumer(Consumer<byte[]> segmentConsumer,
                                                      ConsumerCryptoFailureAction cryptoFailureAction) {
        when(segmentConsumer.receiveAsync()).thenAnswer(invocation -> {
            CompletableFuture<Message<byte[]>> next = receiveFutures.poll();
            return next != null ? next : new CompletableFuture<>();
        });
        when(segmentConsumer.acknowledgeAsync(any(MessageId.class))).thenAnswer(invocation -> {
            ackedMessageIds.add(invocation.getArgument(0));
            return CompletableFuture.completedFuture(null);
        });
        when(segmentConsumer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        doReturn(CompletableFuture.completedFuture(segmentConsumer)).when(v4).subscribeSegmentAsync(any(), any());

        DagWatchClient watch = mock(DagWatchClient.class);
        when(watch.topicName()).thenReturn(TOPIC);
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        conf.setCryptoFailureAction(cryptoFailureAction);
        DeadLetterPolicy dlqPolicy = DeadLetterPolicy.builder()
                .maxRedeliverCount(0)
                .deadLetterTopic("topic://public/default/dlq-test-DLQ")
                .build();

        return ScalableQueueConsumer.createAsyncImpl(
                client, Schema.bytes(), conf, watch, layout(0), null, dlqPolicy).join();
    }

    /** A v4 message that has already been redelivered {@code redeliveryCount} times. */
    @SuppressWarnings("unchecked")
    private static Message<byte[]> redeliveredMessage(String payload, int redeliveryCount, MessageId messageId) {
        Message<byte[]> msg = mock(Message.class);
        when(msg.getRedeliveryCount()).thenReturn(redeliveryCount);
        when(msg.getData()).thenReturn(payload.getBytes(StandardCharsets.UTF_8));
        when(msg.hasKey()).thenReturn(false);
        when(msg.getEventTime()).thenReturn(0L);
        when(msg.getProperties()).thenReturn(null);
        when(msg.getMessageId()).thenReturn(messageId);
        return msg;
    }

    /** A single active segment 0, so the consumer subscribes to exactly one segment. */
    private static ClientSegmentLayout layout(long epoch) {
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(epoch);
        dag.addSegment().setSegmentId(0).setHashStart(0).setHashEnd(0xffff)
                .setState(SegmentState.ACTIVE).setCreatedAtEpoch(0);
        return ClientSegmentLayout.fromProto(dag, TOPIC);
    }
}
