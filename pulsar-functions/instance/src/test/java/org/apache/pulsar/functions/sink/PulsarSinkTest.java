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
package org.apache.pulsar.functions.sink;

import static org.apache.pulsar.functions.instance.ProducerCache.CacheArea.SINK_RECORD_CACHE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import lombok.Getter;
import lombok.Setter;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.GenericRecordBuilder;
import org.apache.pulsar.client.api.schema.GenericSchema;
import org.apache.pulsar.client.api.schema.RecordSchemaBuilder;
import org.apache.pulsar.client.api.schema.SchemaBuilder;
import org.apache.pulsar.client.impl.ConnectionPool;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.FunctionConfig.ProcessingGuarantees;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.api.SerDe;
import org.apache.pulsar.functions.instance.ProducerCache;
import org.apache.pulsar.functions.instance.SinkRecord;
import org.apache.pulsar.functions.instance.stats.ComponentStatsManager;
import org.apache.pulsar.functions.sink.PulsarSink.PulsarSinkProcessorBase;
import org.apache.pulsar.functions.source.PulsarRecord;
import org.apache.pulsar.functions.source.SingleConsumerPulsarSource;
import org.apache.pulsar.functions.source.SingleConsumerPulsarSourceConfig;
import org.apache.pulsar.functions.source.TopicSchema;
import org.apache.pulsar.io.core.SinkContext;
import org.apache.pulsar.io.core.SourceContext;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class PulsarSinkTest {

    private static final String TOPIC = "test_result";

    public static class TestSerDe implements SerDe<String> {

        @Override
        public String deserialize(byte[] input) {
            return null;
        }

        @Override
        public byte[] serialize(String input) {
            return new byte[0];
        }
    }

    /**
     * Verify that JavaInstance does not support functions that take Void type as input.
     */
    @SuppressWarnings("unchecked")
    private static PulsarClientImpl getPulsarClient() throws PulsarClientException {
        PulsarClientImpl pulsarClient = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(pulsarClient.getCnxPool()).thenReturn(connectionPool);
        ConsumerBuilder<?> consumerBuilder = mock(ConsumerBuilder.class);
        doReturn(consumerBuilder).when(consumerBuilder).topics(anyList());
        doReturn(consumerBuilder).when(consumerBuilder).subscriptionName(anyString());
        doReturn(consumerBuilder).when(consumerBuilder).subscriptionType(any());
        doReturn(consumerBuilder).when(consumerBuilder).ackTimeout(anyLong(), any());
        Consumer<?> consumer = mock(Consumer.class);
        doReturn(consumer).when(consumerBuilder).subscribe();
        doReturn(consumerBuilder).when(pulsarClient).newConsumer(any());
        doReturn(CompletableFuture.completedFuture(Optional.empty())).when(pulsarClient).getSchema(anyString());

        ProducerBuilder<?> producerBuilder = mock(ProducerBuilder.class);
        doReturn(producerBuilder).when(producerBuilder).blockIfQueueFull(anyBoolean());
        doReturn(producerBuilder).when(producerBuilder).enableBatching(anyBoolean());
        doReturn(producerBuilder).when(producerBuilder).batchingMaxPublishDelay(anyLong(), any());
        doReturn(producerBuilder).when(producerBuilder).compressionType(any());
        doReturn(producerBuilder).when(producerBuilder).hashingScheme(any());
        doReturn(producerBuilder).when(producerBuilder).messageRoutingMode(any());
        doReturn(producerBuilder).when(producerBuilder).messageRouter(any());
        doReturn(producerBuilder).when(producerBuilder).topic(anyString());
        doReturn(producerBuilder).when(producerBuilder).producerName(anyString());
        doReturn(producerBuilder).when(producerBuilder).property(anyString(), anyString());
        doReturn(producerBuilder).when(producerBuilder).properties(any());
        doReturn(producerBuilder).when(producerBuilder).sendTimeout(anyInt(), any());

        CompletableFuture<MessageId> completableFuture = new CompletableFuture<>();
        completableFuture.complete(mock(MessageId.class));
        TypedMessageBuilder<?> typedMessageBuilder = mock(TypedMessageBuilder.class);
        doReturn(completableFuture).when(typedMessageBuilder).sendAsync();

        Producer<?> producer = mock(Producer.class);
        doReturn(producer).when(producerBuilder).create();
        doReturn(typedMessageBuilder).when(producer).newMessage();
        doReturn(typedMessageBuilder).when(producer).newMessage(any(Schema.class));
        doReturn(CompletableFuture.completedFuture(null)).when(producer).flushAsync();

        doReturn(producerBuilder).when(pulsarClient).newProducer();
        doReturn(producerBuilder).when(pulsarClient).newProducer(any());

        return pulsarClient;
    }

    ProducerCache producerCache;

    @BeforeMethod(alwaysRun = true)
    public void setup() {
        producerCache = new ProducerCache();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        producerCache.close();
        producerCache = null;
    }

    private static PulsarSinkConfig getPulsarConfigs() {
        PulsarSinkConfig pulsarConfig = new PulsarSinkConfig();
        pulsarConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE);
        pulsarConfig.setTopic(TOPIC);
        pulsarConfig.setSerdeClassName(TopicSchema.DEFAULT_SERDE);
        pulsarConfig.setTypeClassName(String.class.getName());
        return pulsarConfig;
    }

    @DataProvider
    public Object[][] deliveryTimes() {
        List<Object[]> cases = new ArrayList<>();
        for (ProcessingGuarantees guarantee : ProcessingGuarantees.values()) {
            for (Long timestamp : new Long[]{null, 1893456000000L, 0L, 1L, Long.MAX_VALUE}) {
                cases.add(new Object[]{timestamp, false, guarantee});
                cases.add(new Object[]{timestamp, true, guarantee});
            }
        }
        return cases.toArray(new Object[0][]);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFailedPublishBlocksHigherSequenceUntilReplay() throws Exception {
        PulsarClient client = getPulsarClient();
        PulsarSinkConfig config = getPulsarConfigs();
        config.setProcessingGuarantees(ProcessingGuarantees.EFFECTIVELY_ONCE);
        PulsarSink<String> sink = new PulsarSink<>(client, config, Map.of(),
                mock(ComponentStatsManager.class), getClass().getClassLoader(), producerCache);
        sink.open(Map.of(), mock(SinkContext.class));
        SingleConsumerPulsarSourceConfig input = new SingleConsumerPulsarSourceConfig();
        input.setOrderFunctionResults(true);
        input.setProcessingGuarantees(ProcessingGuarantees.EFFECTIVELY_ONCE);
        SourceContext context = mock(SourceContext.class);
        Consumer<String> consumer = mock(Consumer.class);
        when(consumer.acknowledgeCumulativeAsync(any(Message.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        class Source extends SingleConsumerPulsarSource<String> {
            Source() {
                super(client, input, Map.of(), PulsarSinkTest.class.getClassLoader());
                sourceContext = context;
            }

            PulsarRecord<String> record(int sequence) {
                Message<String> message = mock(Message.class);
                when(message.getTopicName()).thenReturn("input");
                when(message.getMessageId()).thenReturn(new MessageIdImpl(0, sequence, -1));
                return (PulsarRecord<String>) buildRecord(consumer, message);
            }
        }
        Source source = new Source();
        TypedMessageBuilder<?> builder = client.newProducer().create().newMessage();
        doReturn(builder).when(builder).property(anyString(), anyString());
        CompletableFuture<MessageId> first = new CompletableFuture<>();
        when(builder.sendAsync()).thenReturn(first).thenReturn(CompletableFuture.completedFuture(MessageId.latest));
        sink.write(new SinkRecord<>(source.record(1), "one"));
        PulsarRecord<String> second = source.record(2);
        sink.write(new SinkRecord<>(second, "two"));
        PulsarRecord<String> filtered = source.record(3);
        filtered.ack();
        verify(builder).sendAsync();
        first.completeExceptionally(new IOException("publish failed"));
        verify(context).fatal(any());
        verify(client.newProducer()).enableBatching(false);
        Assert.expectThrows(ExecutionException.class, () -> filtered.getCompletion().get(5, TimeUnit.SECONDS));
        verify(builder).sendAsync();
        verify(consumer, never()).acknowledgeCumulativeAsync(any(Message.class));

        Source replay = new Source();
        sink.write(new SinkRecord<>(replay.record(1), "one"));
        sink.write(new SinkRecord<>(replay.record(2), "two"));
        verify(builder, times(3)).sendAsync();
        verify(consumer, times(2)).acknowledgeCumulativeAsync(any(Message.class));
    }

    @Test
    public void testDeferredSendSnapshotsReusedBytes() throws Exception {
        PulsarSink<byte[]> sink = new PulsarSink<>(getPulsarClient(), getPulsarConfigs(), Map.of(),
                mock(ComponentStatsManager.class), getClass().getClassLoader(), producerCache);
        var processor = sink.new PulsarSinkEffectivelyOnceProcessor();
        CompletableFuture<Void> previous = new CompletableFuture<>();
        CompletableFuture<Byte> sent = new CompletableFuture<>();
        byte[] value = {1};
        var builder = new TypedMessageBuilderImpl<byte[]>(null, Schema.BYTES) {
            @Override
            public CompletableFuture<MessageId> sendAsync() {
                sent.complete(getMessage().getData()[0]);
                return CompletableFuture.completedFuture(MessageId.latest);
            }
        };
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(new MessageIdImpl(0, 2, -1));
        var input = PulsarRecord.<byte[]>builder().message(message).previousRecord(previous)
                .ackFunction(() -> { }).build();
        processor.sendOutputMessage(builder.value(value), new SinkRecord<>(input, value));
        assertFalse(sent.isDone());
        value[0] = 2;
        previous.complete(null);
        assertEquals(sent.get(5, TimeUnit.SECONDS).byteValue(), (byte) 1);
    }

    @Test
    public void testImmediateSendSnapshotsReusedBytesOnFirstRecord() throws Exception {
        PulsarSink<byte[]> sink = new PulsarSink<>(getPulsarClient(), getPulsarConfigs(), Map.of(),
                mock(ComponentStatsManager.class), getClass().getClassLoader(), producerCache);
        var processor = sink.new PulsarSinkEffectivelyOnceProcessor();
        CompletableFuture<byte[]> sent = new CompletableFuture<>();
        byte[] value = {1};
        var builder = new TypedMessageBuilderImpl<byte[]>(null, Schema.BYTES) {
            @Override
            public CompletableFuture<MessageId> sendAsync() {
                sent.complete(getMessage().getData());
                return CompletableFuture.completedFuture(MessageId.latest);
            }
        };
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(new MessageIdImpl(0, 1, -1));
        var input = PulsarRecord.<byte[]>builder().message(message)
                .ackFunction(() -> { }).build();
        processor.sendOutputMessage(builder.value(value), new SinkRecord<>(input, value));
        value[0] = 2;
        assertEquals(sent.get(5, TimeUnit.SECONDS)[0], (byte) 1);
    }

    @SuppressWarnings("unchecked")
    private static Record<String> sourceRecord(String partition, long sequence) {
        Record<String> record = mock(Record.class);
        when(record.getPartitionId()).thenReturn(Optional.of(partition));
        when(record.getRecordSequence()).thenReturn(Optional.of(sequence));
        return record;
    }

    private PulsarSink<String> openSourceSink(PulsarClient client, SinkContext context, ComponentStatsManager stats)
            throws Exception {
        PulsarSinkConfig config = getPulsarConfigs();
        config.setProcessingGuarantees(ProcessingGuarantees.EFFECTIVELY_ONCE);
        PulsarSink<String> sink = new PulsarSink<>(client, config, Map.of(), stats, getClass().getClassLoader(),
                producerCache);
        sink.open(Map.of(), context);
        return sink;
    }

    private static FutureTask<Void> writeNextRecord(PulsarSink<String> sink, Record<String> record) {
        FutureTask<Void> write = new FutureTask<>(() -> sink.write(new SinkRecord<>(record, "two")), null);
        Thread instance = new Thread(write);
        instance.start();
        // Complete the first send only after the instance has either waited for it or sent past it.
        Awaitility.await().until(() -> instance.getState() == Thread.State.WAITING || write.isDone());
        return write;
    }

    @Test
    public void testFailedSourcePublishBlocksHigherSequence() throws Exception {
        PulsarClient client = getPulsarClient();
        SinkContext context = mock(SinkContext.class);
        ComponentStatsManager stats = mock(ComponentStatsManager.class);
        try (PulsarSink<String> sink = openSourceSink(client, context, stats)) {
            Record<String> first = sourceRecord("partition-1", 1);
            Record<String> second = sourceRecord("partition-1", 2);
            TypedMessageBuilder<?> builder = client.newProducer().create().newMessage();
            CompletableFuture<MessageId> publish = new CompletableFuture<>();
            when(builder.sendAsync()).thenReturn(publish)
                    .thenReturn(CompletableFuture.completedFuture(MessageId.latest));

            sink.write(new SinkRecord<>(first, "one"));
            FutureTask<Void> write = writeNextRecord(sink, second);
            publish.completeExceptionally(new IOException("publish failed"));
            write.get(5, TimeUnit.SECONDS);

            verify(first).fail();
            verify(first, never()).ack();
            verify(second, never()).ack();
            verify(second).fail();
            verify(builder).sendAsync();
            verify(stats).incrSinkExceptions(any(Exception.class));
            verify(context).fatal(any());
        }
    }

    @Test(timeOut = 10000)
    public void testSourcePublishesInOrderPerPartition() throws Exception {
        PulsarClient client = getPulsarClient();
        SinkContext context = mock(SinkContext.class);
        try (PulsarSink<String> sink = openSourceSink(client, context, mock(ComponentStatsManager.class))) {
            Record<String> first = sourceRecord("partition-1", 1);
            Record<String> other = sourceRecord("partition-2", 1);
            Record<String> second = sourceRecord("partition-1", 2);
            when(second.getDestinationTopic()).thenReturn(Optional.of("another-topic"));
            TypedMessageBuilder<?> builder = client.newProducer().create().newMessage();
            CompletableFuture<MessageId> publish = new CompletableFuture<>();
            when(builder.sendAsync()).thenReturn(publish)
                    .thenReturn(CompletableFuture.completedFuture(MessageId.latest));

            sink.write(new SinkRecord<>(first, "one"));
            sink.write(new SinkRecord<>(other, "independent"));
            verify(other).ack();
            FutureTask<Void> write = writeNextRecord(sink, second);
            verify(builder, times(2)).sendAsync();
            publish.complete(MessageId.earliest);
            write.get(5, TimeUnit.SECONDS);

            var order = inOrder(first, builder, second);
            order.verify(first).ack();
            order.verify(builder).sendAsync();
            order.verify(second).ack();
            verify(context, never()).fatal(any());
        }
    }

    @Test
    public void testSourcePublishStopsEvenWhenFailThrows() throws Exception {
        PulsarClient client = getPulsarClient();
        SinkContext context = mock(SinkContext.class);
        try (PulsarSink<String> sink = openSourceSink(client, context, mock(ComponentStatsManager.class))) {
            Record<String> first = sourceRecord("partition-1", 1);
            doThrow(new IllegalStateException("connector failure")).when(first).fail();
            TypedMessageBuilder<?> builder = client.newProducer().create().newMessage();
            when(builder.sendAsync()).thenThrow(new IllegalArgumentException("publish failed"));

            sink.write(new SinkRecord<>(first, "one"));
            sink.write(new SinkRecord<>(sourceRecord("partition-1", 2), "two"));

            verify(first).fail();
            verify(context).fatal(any());
            verify(builder).sendAsync();
        }
    }

    @Test
    public void testCloseReleasesWaitingSourceWrite() throws Exception {
        PulsarClient client = getPulsarClient();
        SinkContext context = mock(SinkContext.class);
        Record<String> second = sourceRecord("partition-1", 2);
        TypedMessageBuilder<?> builder = client.newProducer().create().newMessage();
        CompletableFuture<MessageId> publish = new CompletableFuture<>();
        when(builder.sendAsync()).thenReturn(publish);
        FutureTask<Void> write;
        try (PulsarSink<String> sink = openSourceSink(client, context, mock(ComponentStatsManager.class))) {
            sink.write(new SinkRecord<>(sourceRecord("partition-1", 1), "one"));
            write = writeNextRecord(sink, second);
        }
        write.get(5, TimeUnit.SECONDS);
        publish.complete(MessageId.earliest);
        verify(builder).sendAsync();
        verify(second).fail();
        verify(second, never()).ack();
        verify(context, never()).fatal(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSourceConnectorKeepsBatchingInEffectivelyOnceMode() throws Exception {
        PulsarClient client = getPulsarClient();
        PulsarSinkConfig config = getPulsarConfigs();
        config.setProcessingGuarantees(ProcessingGuarantees.EFFECTIVELY_ONCE);
        PulsarSink<String> sink = new PulsarSink<>(client, config, Map.of(),
                mock(ComponentStatsManager.class), getClass().getClassLoader(), producerCache);
        sink.open(Map.of(), mock(SinkContext.class));
        Record<String> source = mock(Record.class);
        when(source.getDeliverAtTime()).thenReturn(Optional.empty());
        when(source.getDestinationTopic()).thenReturn(Optional.of(TOPIC));
        when(source.getEventTime()).thenReturn(Optional.of(123L));
        when(source.getPartitionId()).thenReturn(Optional.of("partition-1"));
        when(source.getRecordSequence()).thenReturn(Optional.of(7L));
        when(source.getProperties()).thenReturn(Map.of());
        TypedMessageBuilder<?> builder = client.newProducer().create().newMessage();
        when(builder.sendAsync()).thenReturn(CompletableFuture.completedFuture(MessageId.earliest));

        sink.write(new SinkRecord<>(source, "value"));

        verify(builder).sendAsync();
        verify(client.newProducer(), never()).enableBatching(false);
        verify(source).ack();
        sink.close();
    }

    @Test(dataProvider = "deliveryTimes")
    @SuppressWarnings("unchecked")
    public void testDeliverAtTime(Long timestamp, boolean forwardProperties, ProcessingGuarantees guarantee)
            throws Exception {
        PulsarClient pulsarClient = getPulsarClient();
        PulsarSinkConfig config = getPulsarConfigs();
        config.setForwardSourceMessageProperty(forwardProperties);
        config.setProcessingGuarantees(guarantee);
        PulsarSink<String> sink = new PulsarSink<>(pulsarClient, config, Map.of(),
                mock(ComponentStatsManager.class), getClass().getClassLoader(), producerCache);
        sink.open(Map.of(), mock(SinkContext.class));
        Record<String> source = mock(Record.class);
        when(source.getDeliverAtTime()).thenReturn(Optional.ofNullable(timestamp));
        // A similarly named user property remains ordinary data.
        Map<String, String> properties = Map.of("pulsar.deliver_at", "not-a-timestamp");
        when(source.getProperties()).thenReturn(properties);
        when(source.getDestinationTopic()).thenReturn(Optional.of("routed-topic"));
        when(source.getEventTime()).thenReturn(Optional.of(123L));
        when(source.getPartitionId()).thenReturn(Optional.of("partition-1"));
        when(source.getRecordSequence()).thenReturn(Optional.of(7L));
        TypedMessageBuilder<?> builder = pulsarClient.newProducer().create().newMessage();
        CompletableFuture<MessageId> sent = new CompletableFuture<>();
        when(builder.sendAsync()).thenReturn(sent);

        sink.write(new SinkRecord<>(source, "value"));

        if (timestamp == null) {
            verify(builder, never()).deliverAt(anyLong());
        } else {
            verify(builder).deliverAt(timestamp);
        }
        verify(builder).eventTime(123L);
        verify(builder, times(forwardProperties ? 1 : 0)).properties(properties);
        verify(pulsarClient.newProducer()).topic("routed-topic");
        verify(builder).sendAsync();
        verify(source, never()).ack();
        sent.complete(MessageId.earliest);
        boolean autoAck = guarantee == ProcessingGuarantees.ATLEAST_ONCE
                || guarantee == ProcessingGuarantees.EFFECTIVELY_ONCE;
        verify(source, times(autoAck ? 1 : 0)).ack();
        if (guarantee == ProcessingGuarantees.EFFECTIVELY_ONCE) {
            verify(builder).sequenceId(7L);
        }
        verify(source, never()).fail();
        sink.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInvalidDeliveryTimeFailsRecordAndContinues() throws Exception {
        PulsarClient pulsarClient = getPulsarClient();
        ComponentStatsManager stats = mock(ComponentStatsManager.class);
        PulsarSink<String> sink = new PulsarSink<>(pulsarClient, getPulsarConfigs(), Map.of(),
                stats, getClass().getClassLoader(), producerCache);
        sink.open(Map.of(), mock(SinkContext.class));
        Record<String> source = mock(Record.class);
        when(source.getDeliverAtTime()).thenReturn(Optional.of(-1L));
        TypedMessageBuilder<?> builder = pulsarClient.newProducer().create().newMessage();

        sink.write(new SinkRecord<>(source, "value"));

        verify(builder, never()).sendAsync();
        verify(source, never()).ack();
        verify(source).fail();
        verify(stats).incrSinkExceptions(any(IllegalArgumentException.class));
        Record<String> nextSource = mock(Record.class);
        when(nextSource.getDeliverAtTime()).thenReturn(Optional.of(1893456000000L));
        sink.write(new SinkRecord<>(nextSource, "next"));
        verify(builder).deliverAt(1893456000000L);
        verify(builder).sendAsync();
        verify(nextSource).ack();
        sink.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDelayedPublishFailureFailsSource() throws Exception {
        PulsarClient pulsarClient = getPulsarClient();
        ComponentStatsManager stats = mock(ComponentStatsManager.class);
        PulsarSink<String> sink = new PulsarSink<>(pulsarClient, getPulsarConfigs(), Map.of(),
                stats, getClass().getClassLoader(), producerCache);
        sink.open(Map.of(), mock(SinkContext.class));
        Record<String> source = mock(Record.class);
        when(source.getDeliverAtTime()).thenReturn(Optional.of(1893456000000L));
        TypedMessageBuilder<?> builder = pulsarClient.newProducer().create().newMessage();
        when(builder.sendAsync()).thenReturn(CompletableFuture.failedFuture(new IOException("Publish failed")));

        sink.write(new SinkRecord<>(source, "value"));

        verify(builder).deliverAt(1893456000000L);
        verify(source).fail();
        verify(source, never()).ack();
        verify(stats).incrSinkExceptions(any(Exception.class));
        sink.close();
    }

    @Getter
    @Setter
    public static class ComplexUserDefinedType {
        private String name;
        private Integer age;
    }

    public static class ComplexSerDe implements SerDe<ComplexUserDefinedType> {
        @Override
        public ComplexUserDefinedType deserialize(byte[] input) {
            return null;
        }

        @Override
        public byte[] serialize(ComplexUserDefinedType input) {
            return new byte[0];
        }
    }

    /**
     * Verify that JavaInstance does support functions that output Void type.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testVoidOutputClasses() throws Exception {
        PulsarSinkConfig pulsarConfig = getPulsarConfigs();
        // set type to void
        pulsarConfig.setTypeClassName(Void.class.getName());
        PulsarSink<?> pulsarSink =
                new PulsarSink<>(getPulsarClient(), pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                        Thread.currentThread().getContextClassLoader(), producerCache);

        try {
            Schema<?> schema = pulsarSink.initializeSchema();
            assertNull(schema);
        } catch (Exception ex) {
            ex.printStackTrace();
            assertNull(ex);
            fail();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInconsistentOutputType() throws IOException {
        PulsarSinkConfig pulsarConfig = getPulsarConfigs();
        // set type to be inconsistent to that of SerDe
        pulsarConfig.setTypeClassName(Integer.class.getName());
        pulsarConfig.setSerdeClassName(TestSerDe.class.getName());
        PulsarSink<?> pulsarSink =
                new PulsarSink<>(getPulsarClient(), pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                        Thread.currentThread().getContextClassLoader(), producerCache);
        try {
            pulsarSink.initializeSchema();
            fail("Should fail constructing java instance if function type is inconsistent with serde type");
        } catch (RuntimeException ex) {
            log.error().exception(ex).log("RuntimeException");
            assertTrue(
                    ex.getMessage().startsWith("Inconsistent types found between function input type and serde type:"));
        } catch (Exception ex) {
            log.error().exception(ex).log("Exception");
            fail();
        }
    }

    /**
     * Verify that Default Serializer works fine.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testDefaultSerDe() throws PulsarClientException {

        PulsarSinkConfig pulsarConfig = getPulsarConfigs();
        // set type to void
        pulsarConfig.setTypeClassName(String.class.getName());
        PulsarSink<?> pulsarSink =
                new PulsarSink<>(getPulsarClient(), pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                        Thread.currentThread().getContextClassLoader(), producerCache);

        try {
            pulsarSink.initializeSchema();
        } catch (Exception ex) {
            ex.printStackTrace();
            fail();
        }
    }

    /**
     * Verify that Explicit setting of Default Serializer works fine.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testExplicitDefaultSerDe() throws PulsarClientException {
        PulsarSinkConfig pulsarConfig = getPulsarConfigs();
        // set type to void
        pulsarConfig.setTypeClassName(String.class.getName());
        pulsarConfig.setSerdeClassName(TopicSchema.DEFAULT_SERDE);
        PulsarSink<?> pulsarSink =
                new PulsarSink<>(getPulsarClient(), pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                        Thread.currentThread().getContextClassLoader(), producerCache);

        try {
            pulsarSink.initializeSchema();
        } catch (Exception ex) {
            ex.printStackTrace();
            fail();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testComplexOuputType() throws PulsarClientException {
        PulsarSinkConfig pulsarConfig = getPulsarConfigs();
        // set type to void
        pulsarConfig.setTypeClassName(ComplexUserDefinedType.class.getName());
        pulsarConfig.setSerdeClassName(ComplexSerDe.class.getName());
        PulsarSink<?> pulsarSink =
                new PulsarSink<>(getPulsarClient(), pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                        Thread.currentThread().getContextClassLoader(), producerCache);

        try {
            pulsarSink.initializeSchema();
        } catch (Exception ex) {
            ex.printStackTrace();
            fail();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInitializeSchema() throws Exception {
        PulsarClient pulsarClient = getPulsarClient();

        // generic record type (no serde and no schema type)
        PulsarSinkConfig pulsarSinkConfig = getPulsarConfigs();
        pulsarSinkConfig.setSerdeClassName(null);
        pulsarSinkConfig.setTypeClassName(GenericRecord.class.getName());
        PulsarSink<?> sink = new PulsarSink<>(
            pulsarClient, pulsarSinkConfig, new HashMap<>(), mock(ComponentStatsManager.class),
            Thread.currentThread().getContextClassLoader(), producerCache);
        Schema<?> schema = sink.initializeSchema();
        assertTrue(schema instanceof AutoConsumeSchema);

        // generic record type (default serde and no schema type)
        pulsarSinkConfig = getPulsarConfigs();
        pulsarSinkConfig.setTypeClassName(GenericRecord.class.getName());
        sink = new PulsarSink<>(
            pulsarClient, pulsarSinkConfig, new HashMap<>(), mock(ComponentStatsManager.class),
            Thread.currentThread().getContextClassLoader(), producerCache);
        schema = sink.initializeSchema();
        assertTrue(schema instanceof AutoConsumeSchema);

        // generic record type (no serde and wrong schema type)
        pulsarSinkConfig = getPulsarConfigs();
        pulsarSinkConfig.setSerdeClassName(null);
        pulsarSinkConfig.setSchemaType(SchemaType.AVRO.toString());
        pulsarSinkConfig.setTypeClassName(GenericRecord.class.getName());
        sink = new PulsarSink<>(
            pulsarClient, pulsarSinkConfig, new HashMap<>(), mock(ComponentStatsManager.class),
            Thread.currentThread().getContextClassLoader(), producerCache);
        schema = sink.initializeSchema();
        assertTrue(schema instanceof AutoConsumeSchema);

        // generic record type (no serde and AUTO_CONSUME schema type)
        pulsarSinkConfig = getPulsarConfigs();
        pulsarSinkConfig.setSerdeClassName(null);
        pulsarSinkConfig.setSchemaType(SchemaType.AUTO_CONSUME.toString());
        pulsarSinkConfig.setTypeClassName(GenericRecord.class.getName());
        sink = new PulsarSink<>(
            pulsarClient, pulsarSinkConfig, new HashMap<>(), mock(ComponentStatsManager.class),
            Thread.currentThread().getContextClassLoader(), producerCache);
        schema = sink.initializeSchema();
        assertTrue(schema instanceof AutoConsumeSchema);

        // generic record type (default serde and AUTO_CONSUME schema type)
        pulsarSinkConfig = getPulsarConfigs();
        pulsarSinkConfig.setSchemaType(SchemaType.AUTO_CONSUME.toString());
        pulsarSinkConfig.setTypeClassName(GenericRecord.class.getName());
        sink = new PulsarSink<>(
            pulsarClient, pulsarSinkConfig, new HashMap<>(), mock(ComponentStatsManager.class),
            Thread.currentThread().getContextClassLoader(), producerCache);
        schema = sink.initializeSchema();
        assertTrue(schema instanceof AutoConsumeSchema);
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void testSinkAndMessageRouting() throws Exception {

        String[] topics = {"topic-1", "topic-2", "topic-3", null};
        String defaultTopic = "default";
        PulsarSinkConfig pulsarConfig = getPulsarConfigs();
        pulsarConfig.setTopic(defaultTopic);
        PulsarClient pulsarClient;

        /** test MANUAL **/
        pulsarClient = getPulsarClient();
        pulsarConfig.setProcessingGuarantees(ProcessingGuarantees.MANUAL);
        PulsarSink<String> pulsarSink =
                new PulsarSink<>(pulsarClient, pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                        Thread.currentThread().getContextClassLoader(), producerCache);

        pulsarSink.open(new HashMap<>(), mock(SinkContext.class));
        verify(pulsarClient.newProducer(), times(1)).topic(defaultTopic);

        for (String topic : topics) {

            SinkRecord<String> record = new SinkRecord<>(new Record<String>() {

                @Override
                public String getValue() {
                    return "in1";
                }

                @Override
                @SuppressWarnings("unchecked")
                public Optional<String> getDestinationTopic() {
                    return getTopicOptional(topic);
                }
            }, "out1");


            pulsarSink.write(record);

            Assert.assertTrue(pulsarSink.pulsarSinkProcessor instanceof PulsarSink.PulsarSinkManualProcessor);
            PulsarSink.PulsarSinkManualProcessor pulsarSinkManualProcessor =
                    (PulsarSink.PulsarSinkManualProcessor) pulsarSink.pulsarSinkProcessor;
            if (topic != null) {
                Assert.assertTrue(producerCache.containsKey(SINK_RECORD_CACHE, topic));
            } else {
                Assert.assertTrue(producerCache.containsKey(SINK_RECORD_CACHE, defaultTopic));
            }
            String actualTopic = topic != null ? topic : defaultTopic;
            verify(pulsarClient.newProducer(), times(1)).topic(actualTopic);
        }

        /** test At-least-once **/
        pulsarClient = getPulsarClient();
        pulsarConfig.setProcessingGuarantees(ProcessingGuarantees.ATLEAST_ONCE);
        pulsarSink = new PulsarSink<>(pulsarClient, pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                Thread.currentThread().getContextClassLoader(), producerCache);

        pulsarSink.open(new HashMap<>(), mock(SinkContext.class));

        for (String topic : topics) {

            SinkRecord<String> record = new SinkRecord<>(new Record<String>() {

                @Override
                public String getValue() {
                    return "in1";
                }

                @Override
                @SuppressWarnings("unchecked")
                public Optional<String> getDestinationTopic() {
                    return getTopicOptional(topic);
                }
            }, "out1");
            pulsarSink.write(record);

            Assert.assertTrue(pulsarSink.pulsarSinkProcessor instanceof PulsarSink.PulsarSinkAtLeastOnceProcessor);
            PulsarSink.PulsarSinkAtLeastOnceProcessor pulsarSinkAtLeastOnceProcessor =
                    (PulsarSink.PulsarSinkAtLeastOnceProcessor) pulsarSink.pulsarSinkProcessor;
            if (topic != null) {
                Assert.assertTrue(producerCache.containsKey(SINK_RECORD_CACHE, topic));
            } else {
                Assert.assertTrue(producerCache.containsKey(SINK_RECORD_CACHE, defaultTopic));
            }
        }

        /** test At-most-once **/
        pulsarClient = getPulsarClient();
        pulsarConfig.setProcessingGuarantees(ProcessingGuarantees.ATMOST_ONCE);
        pulsarSink = new PulsarSink<>(pulsarClient, pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                Thread.currentThread().getContextClassLoader(), producerCache);

        pulsarSink.open(new HashMap<>(), mock(SinkContext.class));

        for (String topic : topics) {

            SinkRecord<String> record = new SinkRecord<>(new Record<String>() {
                @Override
                public Optional<String> getKey() {
                    return Optional.empty();
                }

                @Override
                public String getValue() {
                    return "in1";
                }

                @Override
                @SuppressWarnings("unchecked")
                public Optional<String> getDestinationTopic() {
                    return getTopicOptional(topic);
                }
            }, "out1");


            pulsarSink.write(record);

            Assert.assertTrue(pulsarSink.pulsarSinkProcessor instanceof PulsarSink.PulsarSinkAtMostOnceProcessor);
            PulsarSink.PulsarSinkAtMostOnceProcessor pulsarSinkAtLeastOnceProcessor =
                    (PulsarSink.PulsarSinkAtMostOnceProcessor) pulsarSink.pulsarSinkProcessor;
            if (topic != null) {
                Assert.assertTrue(producerCache.containsKey(SINK_RECORD_CACHE, topic));
            } else {
                Assert.assertTrue(producerCache.containsKey(SINK_RECORD_CACHE, defaultTopic));
            }
        }

        /** test Effectively-once **/
        pulsarClient = getPulsarClient();
        pulsarConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.EFFECTIVELY_ONCE);
        pulsarSink = new PulsarSink<>(pulsarClient, pulsarConfig, new HashMap<>(), mock(ComponentStatsManager.class),
                Thread.currentThread().getContextClassLoader(), producerCache);

        pulsarSink.open(new HashMap<>(), mock(SinkContext.class));

        for (String topic : topics) {

            SinkRecord<String> record = new SinkRecord<>(new Record<String>() {
                @Override
                public Optional<String> getKey() {
                    return Optional.empty();
                }

                @Override
                public String getValue() {
                    return "in1";
                }

                @Override
                public Optional<String> getDestinationTopic() {
                    return getTopicOptional(topic);
                }

                @Override
                public Optional<String> getPartitionId() {
                    if (topic != null) {
                        return Optional.of(topic + "-id-1");
                    } else {
                        return Optional.of(defaultTopic + "-id-1");
                    }
                }

                @Override
                public Optional<Integer> getPartitionIndex() {
                    return Optional.of(1);
                }

                @Override
                @SuppressWarnings("unchecked")
                public Optional<Long> getRecordSequence() {
                    return Optional.of(1L);
                }
            }, "out1");


            assertEquals(1, record.getPartitionIndex().get().intValue());
            pulsarSink.write(record);

            Assert.assertTrue(pulsarSink.pulsarSinkProcessor instanceof PulsarSink.PulsarSinkEffectivelyOnceProcessor);
            PulsarSink.PulsarSinkEffectivelyOnceProcessor pulsarSinkEffectivelyOnceProcessor =
                    (PulsarSink.PulsarSinkEffectivelyOnceProcessor) pulsarSink.pulsarSinkProcessor;
            if (topic != null) {
                Assert.assertTrue(producerCache
                        .containsKey(SINK_RECORD_CACHE, topic, String.format("%s-id-1", topic)));
            } else {
                Assert.assertTrue(producerCache
                        .containsKey(SINK_RECORD_CACHE,
                                defaultTopic, String.format("%s-id-1", defaultTopic)
                        ));
            }

            String expectedTopicName = topic != null ? topic : defaultTopic;
            verify(pulsarClient.newProducer(), times(1)).topic(expectedTopicName);
            String expectedProducerName = String.format("%s-id-1", expectedTopicName);
            verify(pulsarClient.newProducer(), times(1)).producerName(expectedProducerName);
        }
    }

    @Test
    public void testWriteGenericRecordsAtMostOnce() throws Exception {
        testWriteGenericRecords(ProcessingGuarantees.ATMOST_ONCE);
    }

    @Test
    public void testWriteGenericRecordsAtLeastOnce() throws Exception {
        testWriteGenericRecords(ProcessingGuarantees.ATLEAST_ONCE);
    }

    @Test
    public void testWriteGenericRecordsEOS() throws Exception {
        testWriteGenericRecords(ProcessingGuarantees.EFFECTIVELY_ONCE);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void testWriteGenericRecords(ProcessingGuarantees guarantees) throws Exception {
        String defaultTopic = "default";

        PulsarSinkConfig sinkConfig = getPulsarConfigs();
        sinkConfig.setTopic(defaultTopic);
        sinkConfig.setTypeClassName(GenericRecord.class.getName());
        sinkConfig.setProcessingGuarantees(guarantees);

        PulsarClient client = getPulsarClient();
        PulsarSink<GenericRecord> pulsarSink = new PulsarSink<>(
            client, sinkConfig, new HashMap<>(), mock(ComponentStatsManager.class),
            Thread.currentThread().getContextClassLoader(), producerCache);

        pulsarSink.open(new HashMap<>(), mock(SinkContext.class));

        if (ProcessingGuarantees.ATMOST_ONCE == guarantees) {
            assertTrue(pulsarSink.pulsarSinkProcessor instanceof PulsarSink.PulsarSinkAtMostOnceProcessor);
        } else if (ProcessingGuarantees.ATLEAST_ONCE == guarantees) {
            assertTrue(pulsarSink.pulsarSinkProcessor instanceof PulsarSink.PulsarSinkAtLeastOnceProcessor);
        } else {
            assertTrue(pulsarSink.pulsarSinkProcessor instanceof PulsarSink.PulsarSinkEffectivelyOnceProcessor);
        }
        PulsarSinkProcessorBase processor = (PulsarSinkProcessorBase) pulsarSink.pulsarSinkProcessor;
        assertFalse(producerCache.containsKey(SINK_RECORD_CACHE, defaultTopic));

        String[] topics = {"topic-1", "topic-2", "topic-3"};
        for (String topic : topics) {

            RecordSchemaBuilder builder = SchemaBuilder.record("MyRecord");
            builder.field("number").type(SchemaType.INT32);
            builder.field("text").type(SchemaType.STRING);
            GenericSchema<GenericRecord> schema = Schema.generic(builder.build(SchemaType.AVRO));

            GenericRecordBuilder recordBuilder = schema.newRecordBuilder();
            recordBuilder.set("number", 1);
            recordBuilder.set("text", topic);

            GenericRecord genericRecord = recordBuilder.build();

            SinkRecord<GenericRecord> record = new SinkRecord<>(new Record<GenericRecord>() {

                @Override
                public Optional<String> getDestinationTopic() {
                    return Optional.of(topic);
                }

                @Override
                public Schema<GenericRecord> getSchema() {
                    return schema;
                }

                @Override
                public GenericRecord getValue() {
                    return genericRecord;
                }

                @Override
                public Optional<String> getPartitionId() {
                    return Optional.of(topic + "-id-1");
                }

                @Override
                @SuppressWarnings("unchecked")
                public Optional<Long> getRecordSequence() {
                    return Optional.of(1L);
                }
            }, genericRecord);

            pulsarSink.write(record);

            if (ProcessingGuarantees.EFFECTIVELY_ONCE == guarantees) {
                assertTrue(producerCache.containsKey(SINK_RECORD_CACHE,
                        topic, String.format("%s-id-1", topic)
                ));
            } else {
                assertTrue(producerCache.containsKey(SINK_RECORD_CACHE, topic));
            }
            String expectedTopicName = topic != null ? topic : defaultTopic;
            verify(client.newProducer(), times(1)).topic(expectedTopicName);
            verify(client, times(1)).newProducer(schema);
        }
    }

    private Optional<String> getTopicOptional(String topic) {
        if (topic != null) {
            return Optional.of(topic);
        } else {
            return Optional.empty();
        }
    }
}
