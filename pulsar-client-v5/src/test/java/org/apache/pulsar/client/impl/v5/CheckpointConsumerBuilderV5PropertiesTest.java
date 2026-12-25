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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.Timer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.v5.Checkpoint;
import org.apache.pulsar.client.api.v5.CheckpointConsumer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ReaderConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableAssignedSegment;
import org.apache.pulsar.common.api.proto.ScalableConsumerAssignment;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentInfoProto;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.mockito.Mockito;
import org.testng.annotations.Test;

/**
 * {@code CheckpointConsumerBuilderV5.property(...)} and {@code properties(...)} must reach the
 * consumer metadata of every per-segment reader, in both the unmanaged and the consumer-group
 * creation paths.
 *
 * <p>The v4 client and its connection are mocked, so the test drives the real builder and consumer
 * code: the DAG watch session is fed an initial layout and every segment reader creation is
 * captured with the reader configuration it was given.
 */
public class CheckpointConsumerBuilderV5PropertiesTest {

    private static final String TOPIC = "topic://public/default/checkpoint-builder-properties-test";
    private static final String SEGMENT_TOPIC =
            "segment://public/default/checkpoint-builder-properties-test/0000-ffff-0";
    private static final String SINGLE_KEY = "checkpoint.prop.single";
    private static final String SINGLE_VALUE = "single-value";
    private static final String MULTIPLE_KEY = "checkpoint.prop.multiple";
    private static final String MULTIPLE_VALUE = "multiple-value";

    @Test
    public void testPropertiesReachSegmentReaders() throws Exception {
        new Harness().createUnmanagedAndAssert();
    }

    @Test
    public void testPropertiesReachSegmentReadersInConsumerGroup() throws Exception {
        new Harness().createManagedAndAssert();
    }

    @Test
    public void testNullPropertyKeyFailsAtTheCall() {
        CheckpointConsumerBuilderV5<String> builder =
                new CheckpointConsumerBuilderV5<>(mock(PulsarClientV5.class), Schema.string());
        assertThatThrownBy(() -> builder.property(null, "value")).isInstanceOf(NullPointerException.class);
        Map<String, String> withNullKey = new HashMap<>();
        withNullKey.put(null, "value");
        assertThatThrownBy(() -> builder.properties(withNullKey)).isInstanceOf(NullPointerException.class);
    }

    private static Map<String, String> expectedProperties() {
        return Map.of(SINGLE_KEY, SINGLE_VALUE, MULTIPLE_KEY, MULTIPLE_VALUE);
    }

    /** One active segment covering the whole hash range, as the broker's DAG would report it. */
    private static ScalableTopicDAG initialLayout() {
        return new ScalableTopicDAG()
                .setEpoch(1L)
                .addAllSegments(List.of(new SegmentInfoProto()
                        .setSegmentId(0)
                        .setHashStart(0)
                        .setHashEnd(0xffff)
                        .setState(SegmentState.ACTIVE)
                        .setCreatedAtEpoch(0L)
                        .setCreatedAtMs(0L)));
    }

    /** The initial assignment the mocked controller returns for the managed path. */
    private static ScalableConsumerAssignment assignment() {
        return new ScalableConsumerAssignment()
                .setLayoutEpoch(1L)
                .addAllSegments(List.of(new ScalableAssignedSegment()
                        .setSegmentId(0)
                        .setHashStart(0)
                        .setHashEnd(0xffff)
                        .setSegmentTopic(SEGMENT_TOPIC)));
    }

    /**
     * A V5 client over a mocked v4 client and connection. Segment reader creations are captured
     * with all their arguments, and every DAG watch session registered on the mocked connection is
     * collected so the test can feed it the initial layout.
     */
    private static final class Harness {

        private final List<ReaderConfigurationData<?>> readerConfs = new ArrayList<>();
        private final List<DagWatchClient> watches = new ArrayList<>();
        private final PulsarClientV5 client;

        @SuppressWarnings("unchecked")
        Harness() {
            ClientCnx cnx = mock(ClientCnx.class);
            ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
            when(cnx.ctx()).thenReturn(ctx);
            when(ctx.writeAndFlush(any())).thenReturn(mock(ChannelFuture.class));
            when(cnx.isSupportsScalableTopics()).thenReturn(true);
            doAnswer(invocation -> {
                watches.add(invocation.getArgument(1));
                return null;
            }).when(cnx).registerDagWatchSession(anyLong(), any());
            doReturn(CompletableFuture.completedFuture(assignment()))
                    .when(cnx).sendScalableSessionRequest(any(ByteBuf.class), anyLong());

            PulsarClientImpl v4Client = mock(PulsarClientImpl.class, invocation -> {
                if ("createSegmentReaderAsync".equals(invocation.getMethod().getName())) {
                    readerConfs.add(invocation.getArgument(0));
                    return CompletableFuture.completedFuture(segmentReader());
                }
                return Mockito.RETURNS_DEFAULTS.answer(invocation);
            });
            when(v4Client.getConnection(anyString()))
                    .thenReturn(CompletableFuture.completedFuture(cnx));
            when(v4Client.getConnectionToServiceUrl())
                    .thenReturn(CompletableFuture.completedFuture(cnx));
            ExecutorProvider externalExecutor = mock(ExecutorProvider.class);
            when(externalExecutor.getExecutor()).thenReturn(MoreExecutors.newDirectExecutorService());
            when(v4Client.externalExecutorProvider()).thenReturn(externalExecutor);
            when(v4Client.timer()).thenReturn(mock(Timer.class));

            client = mock(PulsarClientV5.class);
            when(client.v4Client()).thenReturn(v4Client);
        }

        void createUnmanagedAndAssert() throws Exception {
            CheckpointConsumerBuilderV5<String> builder =
                    new CheckpointConsumerBuilderV5<>(client, Schema.string());
            builder.topic(TOPIC).startPosition(Checkpoint.earliest());
            createAndAssert(builder);
        }

        void createManagedAndAssert() throws Exception {
            CheckpointConsumerBuilderV5<String> builder =
                    new CheckpointConsumerBuilderV5<>(client, Schema.string());
            builder.topic(TOPIC)
                    .startPosition(Checkpoint.earliest())
                    .consumerGroup("checkpoint-properties-group");
            createAndAssert(builder);
        }

        private void createAndAssert(CheckpointConsumerBuilderV5<String> builder) throws Exception {
            builder.property(SINGLE_KEY, SINGLE_VALUE);
            builder.properties(Map.of(MULTIPLE_KEY, MULTIPLE_VALUE));
            CompletableFuture<CheckpointConsumer<String>> created = builder.createAsync();
            // The builder drives a DAG watch (directly for the unmanaged consumer, through the
            // consumer-group session for the managed one): feed it the initial layout so consumer
            // creation can finish.
            for (DagWatchClient watch : watches) {
                watch.onUpdate(initialLayout(), TOPIC);
            }
            try (CheckpointConsumer<String> consumer = created.get(30, TimeUnit.SECONDS)) {
                assertThat(readerConfs).as("the segment reader must have been created").isNotEmpty();
                assertThat(readerConfs).allSatisfy(conf ->
                        assertThat(conf.getProperties()).containsExactlyInAnyOrderEntriesOf(expectedProperties()));
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Reader<String> segmentReader() {
        Reader<String> reader = mock(Reader.class);
        when(reader.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(reader.readNextAsync()).thenAnswer(__ -> new CompletableFuture<>());
        return reader;
    }
}