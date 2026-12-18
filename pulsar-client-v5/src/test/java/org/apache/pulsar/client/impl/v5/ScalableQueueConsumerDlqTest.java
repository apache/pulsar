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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.util.Timer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.ProducerBuilder;
import org.apache.pulsar.client.api.v5.async.AsyncMessageBuilder;
import org.apache.pulsar.client.api.v5.async.AsyncProducer;
import org.apache.pulsar.client.api.v5.config.DeadLetterPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Tests that {@code ScalableQueueConsumer} retries a failed dead-letter producer creation: a transient
 * failure on one forward must not disable dead-letter forwarding for the rest of the consumer's life.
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
    public void retriesDlqProducerCreationAfterTransientFailure() throws Exception {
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
        when(msgBuilder.send()).thenReturn(CompletableFuture.completedFuture(null));

        // Two already-redelivered messages, each with a distinct message id.
        MessageId msgId1 = mock(MessageId.class);
        Message<byte[]> first = redeliveredMessage("payload-1", 1, msgId1);
        MessageId msgId2 = mock(MessageId.class);
        Message<byte[]> second = redeliveredMessage("payload-2", 2, msgId2);

        // One future per receiveAsync() call; a third call (after the test) never completes.
        CompletableFuture<Message<byte[]>> firstReceive = new CompletableFuture<>();
        CompletableFuture<Message<byte[]>> secondReceive = new CompletableFuture<>();
        receiveFutures.add(firstReceive);
        receiveFutures.add(secondReceive);

        @SuppressWarnings("unchecked")
        Consumer<byte[]> segmentConsumer = mock(Consumer.class);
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
        DeadLetterPolicy dlqPolicy = DeadLetterPolicy.builder()
                .maxRedeliverCount(0)
                .deadLetterTopic("topic://public/default/dlq-test-DLQ")
                .build();

        ScalableQueueConsumer<byte[]> consumer = ScalableQueueConsumer.createAsyncImpl(
                client, Schema.bytes(), conf, watch, layout(0), null, dlqPolicy).join();
        try {
            // First delivery: the DLQ producer creation fails (transient). The message is left
            // un-acked for redelivery.
            firstReceive.complete(first);
            // Sanity: the DLQ path is live — the first delivery did reach forwardToDlq and attempted
            // to create the producer. (If this ever fails, the test itself is broken, not the bug.)
            verify(builder, atLeastOnce()).createAsync();

            // Second delivery (the message is redelivered): the forward must retry the producer
            // creation, which now succeeds, so the message reaches the DLQ and is acked.
            secondReceive.complete(second);

            // Wait for the redelivered message to be forwarded to the DLQ (acked).
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!ackedMessageIds.contains(msgId2) && System.nanoTime() < deadlineNanos) {
                Thread.sleep(20);
            }
            assertTrue(ackedMessageIds.contains(msgId2),
                    "The redelivered message must be forwarded to the dead-letter topic: after the first "
                    + "DLQ producer creation failed, the next forward must retry the creation.");
        } finally {
            consumer.close();
        }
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
