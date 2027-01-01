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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.api.v5.Checkpoint;
import org.apache.pulsar.client.api.v5.CheckpointConsumer;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.conf.ReaderConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandScalableTopicSubscribe;
import org.apache.pulsar.common.api.proto.ScalableAssignedSegment;
import org.apache.pulsar.common.api.proto.ScalableConsumerAssignment;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentInfoProto;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A builder is changed while a consumer is being created with it: the consumer must not get the new values. The v4
 * client and its connection are mocked, so that the topic's layout arrives only after the change.
 */
public class BuilderChangedWhileCreatingTest {

    private static final String TOPIC = "topic://public/default/builder-changed-test";
    private static final String SEGMENT_TOPIC = "segment://public/default/builder-changed-test/0000-ffff-0";

    private final List<DagWatchClient> watches = new ArrayList<>();
    private final List<CommandScalableTopicSubscribe> registrations = new ArrayList<>();
    private final List<ReaderConfigurationData<?>> readerConfs = new ArrayList<>();
    private final List<ConsumerConfigurationData<?>> consumerConfs = new ArrayList<>();
    private PulsarClientV5 client;

    @BeforeMethod
    @SuppressWarnings("unchecked")
    public void setup() {
        watches.clear();
        registrations.clear();
        readerConfs.clear();
        consumerConfs.clear();

        ClientCnx cnx = mock(ClientCnx.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(cnx.ctx()).thenReturn(ctx);
        when(ctx.writeAndFlush(any())).thenAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            return mock(ChannelFuture.class);
        });
        when(cnx.isSupportsScalableTopics()).thenReturn(true);
        doAnswer(invocation -> {
            watches.add(invocation.getArgument(1));
            return null;
        }).when(cnx).registerDagWatchSession(anyLong(), any());
        when(cnx.sendScalableSessionRequest(any(ByteBuf.class), anyLong())).thenAnswer(invocation -> {
            BaseCommand cmd = parse(invocation.getArgument(0));
            if (cmd.hasScalableTopicSubscribe()) {
                registrations.add(cmd.getScalableTopicSubscribe());
            }
            return CompletableFuture.completedFuture(assignment());
        });

        PulsarClientImpl v4Client = mock(PulsarClientImpl.class);
        when(v4Client.getConnection(anyString())).thenReturn(CompletableFuture.completedFuture(cnx));
        when(v4Client.getConnectionToServiceUrl()).thenReturn(CompletableFuture.completedFuture(cnx));
        when(v4Client.getConfiguration()).thenReturn(new ClientConfigurationData());
        when(v4Client.timer()).thenReturn(mock(Timer.class));
        ExecutorProvider externalExecutor = mock(ExecutorProvider.class);
        when(externalExecutor.getExecutor()).thenReturn(MoreExecutors.newDirectExecutorService());
        when(v4Client.externalExecutorProvider()).thenReturn(externalExecutor);
        when(v4Client.createSegmentReaderAsync(any(), any())).thenAnswer(invocation -> {
            readerConfs.add(invocation.getArgument(0));
            Reader<Object> reader = mock(Reader.class);
            when(reader.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
            when(reader.readNextAsync()).thenReturn(new CompletableFuture<>());
            when(reader.getLastMessageIdsAsync()).thenReturn(CompletableFuture.completedFuture(
                    List.of(TopicMessageId.create(SEGMENT_TOPIC, MessageId.earliest))));
            return CompletableFuture.completedFuture(reader);
        });
        when(v4Client.subscribeSegmentAsync(any(), any())).thenAnswer(invocation -> {
            consumerConfs.add(invocation.getArgument(0));
            Consumer<Object> consumer = mock(Consumer.class);
            when(consumer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
            when(consumer.receiveAsync()).thenReturn(new CompletableFuture<>());
            return CompletableFuture.completedFuture(consumer);
        });
        client = mock(PulsarClientV5.class);
        when(client.v4Client()).thenReturn(v4Client);
    }

    @Test
    public void testStreamSubscription() {
        StreamConsumerBuilderV5<String> builder = new StreamConsumerBuilderV5<>(client, Schema.string());
        CompletableFuture<StreamConsumer<String>> subscribing =
                builder.topic(TOPIC).subscriptionName("a").subscribeAsync();
        assertThat(subscribing).isNotDone();
        builder.subscriptionName("b");
        sendLayout();
        assertThat(subscribing).isCompleted();
        assertThat(subscribing.join().subscription()).isEqualTo("a");
        assertThat(registrations).extracting(CommandScalableTopicSubscribe::getSubscription).containsExactly("a");
        assertThat(consumerConfs).hasSize(1);
        assertThat(consumerConfs.get(0).getSubscriptionName()).isEqualTo("a");
    }

    /** The controller treats a second registration with the same name as a reconnect. */
    @Test
    public void testStreamConsumerNameIsGeneratedPerSubscribe() throws Exception {
        StreamConsumerBuilderV5<String> builder = new StreamConsumerBuilderV5<>(client, Schema.string());
        builder.topic(TOPIC).subscriptionName("a");
        CompletableFuture<StreamConsumer<String>> first = builder.subscribeAsync();
        CompletableFuture<StreamConsumer<String>> second = builder.subscribeAsync();
        sendLayout();
        assertThat(first).isCompleted();
        assertThat(second).isCompleted();
        try (StreamConsumer<String> a = first.join(); StreamConsumer<String> b = second.join()) {
            assertThat(a.consumerName()).isNotEmpty();
            assertThat(b.consumerName()).isNotEmpty().isNotEqualTo(a.consumerName());
            assertThat(registrations).extracting(CommandScalableTopicSubscribe::getConsumerName)
                    .containsExactly(a.consumerName(), b.consumerName());
        }
    }

    /** The application changes its map while the consumer is being created. */
    @Test
    public void testSubscriptionProperties() {
        Map<String, String> properties = new HashMap<>(Map.of("key", "value"));
        CompletableFuture<StreamConsumer<String>> stream = new StreamConsumerBuilderV5<>(client, Schema.string())
                .topic(TOPIC).subscriptionName("stream").subscriptionProperties(properties).subscribeAsync();
        CompletableFuture<QueueConsumer<String>> queue = new QueueConsumerBuilderV5<>(client, Schema.string())
                .topic(TOPIC).subscriptionName("queue").subscriptionProperties(properties).subscribeAsync();
        properties.put("key", "changed");
        sendLayout();
        assertThat(stream).isCompleted();
        assertThat(queue).isCompleted();
        assertThat(consumerConfs).hasSize(2).allSatisfy(conf ->
                assertThat(conf.getSubscriptionProperties()).containsExactly(Map.entry("key", "value")));
    }

    @Test
    public void testCheckpointStartPosition() {
        CheckpointConsumerBuilderV5<String> builder = new CheckpointConsumerBuilderV5<>(client, Schema.string());
        CompletableFuture<CheckpointConsumer<String>> creating =
                builder.topic(TOPIC).startPosition(Checkpoint.earliest()).createAsync();
        assertThat(creating).isNotDone();
        builder.startPosition(Checkpoint.latest());
        sendLayout();
        assertThat(creating).isCompleted();
        assertThat(readerConfs).extracting(ReaderConfigurationData::getStartMessageId)
                .containsExactly(MessageId.earliest);
    }

    /** With the latest position, the consumer looks up the segments before it registers with its group. */
    @Test
    public void testCheckpointGroup() {
        CheckpointConsumerBuilderV5<String> builder = new CheckpointConsumerBuilderV5<>(client, Schema.string());
        CompletableFuture<CheckpointConsumer<String>> creating =
                builder.topic(TOPIC).startPosition(Checkpoint.latest()).consumerGroup("a").createAsync();
        assertThat(creating).isNotDone();
        builder.consumerGroup("b");
        sendLayout();
        assertThat(creating).isCompleted();
        assertThat(registrations).extracting(CommandScalableTopicSubscribe::getSubscription).containsExactly("a");
    }

    /** Answers all lookups of the layout, also those that follow from an answer. */
    private void sendLayout() {
        assertThat(watches).isNotEmpty();
        for (int i = 0; i < watches.size(); i++) {
            watches.get(i).onUpdate(new ScalableTopicDAG().setEpoch(1L)
                    .addAllSegments(List.of(new SegmentInfoProto().setSegmentId(0).setHashStart(0).setHashEnd(0xffff)
                            .setState(SegmentState.ACTIVE).setCreatedAtEpoch(0L).setCreatedAtMs(0L))), TOPIC);
        }
    }

    private static ScalableConsumerAssignment assignment() {
        return new ScalableConsumerAssignment().setLayoutEpoch(1L)
                .addAllSegments(List.of(new ScalableAssignedSegment().setSegmentId(0).setHashStart(0)
                        .setHashEnd(0xffff).setSegmentTopic(SEGMENT_TOPIC)));
    }

    private static BaseCommand parse(ByteBuf frame) {
        frame.skipBytes(4); // total size
        BaseCommand cmd = new BaseCommand();
        cmd.parseFrom(frame, (int) frame.readUnsignedInt());
        cmd.materialize();
        frame.release();
        return cmd;
    }
}
