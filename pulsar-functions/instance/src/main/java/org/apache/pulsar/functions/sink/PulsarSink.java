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

import com.google.common.annotations.VisibleForTesting;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import lombok.CustomLog;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.Reflections;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.instance.AbstractSinkRecord;
import org.apache.pulsar.functions.instance.ProducerBuilderFactory;
import org.apache.pulsar.functions.instance.ProducerCache;
import org.apache.pulsar.functions.instance.stats.ComponentStatsManager;
import org.apache.pulsar.functions.instance.v5.V5ProducerFactory;
import org.apache.pulsar.functions.source.PulsarRecord;
import org.apache.pulsar.functions.source.TopicSchema;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.SinkContext;

@CustomLog
public class PulsarSink<T> implements Sink<T> {

    private final PulsarClient client;
    private final V5ProducerFactory v5ProducerFactory;
    private final PulsarSinkConfig pulsarSinkConfig;
    private final Map<String, String> properties;
    private final ClassLoader functionClassLoader;
    private ComponentStatsManager stats;
    private final ProducerCache producerCache;

    @VisibleForTesting
    PulsarSinkProcessor<T> pulsarSinkProcessor;

    private final TopicSchema topicSchema;
    private SinkContext sinkContext;
    private Schema<T> schema;
    private ProducerBuilderFactory producerBuilderFactory;

    private interface PulsarSinkProcessor<T> {

        TypedMessageBuilder<T> newMessage(AbstractSinkRecord<T> record);

        void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record);

        void close() throws Exception;
    }

    abstract class PulsarSinkProcessorBase implements PulsarSinkProcessor<T> {
        protected Producer<T> getProducer(String destinationTopic, Schema<T> schema) {
            return getProducer(destinationTopic, schema, null, null, false);
        }

        protected Producer<T> getProducer(String topicName, Schema<T> schema, String producerName, String partitionId) {
            return getProducer(topicName, schema, producerName, partitionId, false);
        }

        protected Producer<T> getProducer(String topicName, Schema<T> schema, String producerName, String partitionId,
                                          boolean disableBatchingForOrderedOutput) {
            return producerCache.getOrCreateProducer(ProducerCache.CacheArea.SINK_RECORD_CACHE, topicName, partitionId,
                    () -> {
                        Producer<T> producer = createProducer(topicName, schema, producerName,
                                disableBatchingForOrderedOutput);
                        log.info()
                                .attr("producerName", producerName)
                                .attr("topic", topicName)
                                .attr("schema", schema)
                                .attr("partitionId", partitionId)
                                .attr("producer", producer)
                                .log("Initialized producer");
                        return producer;
                    });
        }

        @Override
        public void close() throws Exception {
            // no op
        }

        public Function<Throwable, Void> getPublishErrorHandler(AbstractSinkRecord<T> record, boolean failSource) {

            return throwable -> {
                Record<?> srcRecord = record.getSourceRecord();

                String topic = record.getDestinationTopic().orElse(pulsarSinkConfig.getTopic());

                String errorMsg;
                if (srcRecord instanceof PulsarRecord) {
                    errorMsg = String.format("Failed to publish to topic [%s] with error [%s] with src message id [%s]",
                            topic, throwable.getMessage(), ((PulsarRecord) srcRecord).getMessageId());
                } else {
                    errorMsg = String.format("Failed to publish to topic [%s] with error [%s]", topic,
                            throwable.getMessage());
                    if (record.getRecordSequence().isPresent()) {
                        errorMsg = String.format(errorMsg + " with src sequence id [%s]",
                                record.getRecordSequence().get());
                    }
                }
                log.error().attr("errorMsg", errorMsg).log("Failed to publish to topic");
                stats.incrSinkExceptions(new Exception(errorMsg));
                // after recording the error: failing a record of a V5 stream subscription throws
                if (failSource) {
                    srcRecord.fail();
                }
                return null;
            };
        }
    }

    @VisibleForTesting
    class PulsarSinkAtMostOnceProcessor extends PulsarSinkProcessorBase {
        public PulsarSinkAtMostOnceProcessor() {
            if (!(schema instanceof AutoConsumeSchema)) {
                // initialize default topic
                getProducer(pulsarSinkConfig.getTopic(), schema);
            } else {
                log.debug("The Pulsar producer is not initialized until the first record is"
                        + " published for `AUTO_CONSUME` schema.");
            }
        }

        @Override
        public TypedMessageBuilder<T> newMessage(AbstractSinkRecord<T> record) {
            Schema<T> schemaToWrite = record.getSchema();
            if (!record.shouldSetSchema()) {
                // we are receiving data directly from another Pulsar topic
                // and the Function return type is not a Record
                // we must use the destination topic schema
                schemaToWrite = schema;
            }

            if (schemaToWrite != null) {
                return getProducer(record
                        .getDestinationTopic()
                        .orElse(pulsarSinkConfig.getTopic()), schemaToWrite)
                        .newMessage(schemaToWrite);
            } else {
                return getProducer(record
                        .getDestinationTopic()
                        .orElse(pulsarSinkConfig.getTopic()), null)
                        .newMessage();
            }
        }

        @Override
        public void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {
            msg.sendAsync().thenAccept(messageId -> {
                //no op
            }).exceptionally(getPublishErrorHandler(record, false));
        }
    }

    @VisibleForTesting
    class PulsarSinkAtLeastOnceProcessor extends PulsarSinkAtMostOnceProcessor {
        @Override
        public void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {
            msg.sendAsync()
                    .thenAccept(messageId -> record.ack())
                    .exceptionally(getPublishErrorHandler(record, true));
        }
    }

    @VisibleForTesting
    class PulsarSinkManualProcessor extends PulsarSinkAtMostOnceProcessor {
        @Override
        public void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {
            super.sendOutputMessage(msg, record);
        }
    }

    @VisibleForTesting
    class PulsarSinkEffectivelyOnceProcessor extends PulsarSinkProcessorBase {
        private final Set<String> pendingSourcePartitions = new HashSet<>();
        private boolean closed;

        @Override
        public TypedMessageBuilder<T> newMessage(AbstractSinkRecord<T> record) {
            if (!record.getPartitionId().isPresent()) {
                throw new RuntimeException(
                        "PartitionId needs to be specified for every record while in Effectively-once mode");
            }
            Schema<T> schemaToWrite = record.getSchema();
            if (!record.shouldSetSchema()) {
                // we are receiving data directly from another Pulsar topic
                // and the Function return type is not a Record
                // we must use the destination topic schema
                schemaToWrite = schema;
            }
            String topicName = record.getDestinationTopic().orElse(pulsarSinkConfig.getTopic());
            String partitionId = record.getPartitionId().get();
            String producerName = partitionId;
            boolean orderedFunctionOutput = record.getSourceRecord() instanceof PulsarRecord;
            Producer<T> producer = getProducer(topicName, schemaToWrite, producerName, partitionId,
                    orderedFunctionOutput);
            if (schemaToWrite != null) {
                return producer.newMessage(schemaToWrite);
            } else {
                return producer.newMessage();
            }
        }

        @Override
        public void sendOutputMessage(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {

            if (!record.getRecordSequence().isPresent()) {
                throw new RuntimeException(
                        "RecordSequence needs to be specified for every record while in Effectively-once mode");
            }

            // assign sequence id to output message for idempotent producing
            msg.sequenceId(record.getRecordSequence().get());
            // A higher sequence id persisted first would cause deduplication to discard the replay.
            if (record.getSourceRecord() instanceof PulsarRecord<?> input) {
                if (msg instanceof TypedMessageBuilderImpl<?> builder) {
                    builder.snapshotValue();
                }
                input.runAfterPrevious(() -> msg.sendAsync().thenAccept(messageId -> record.ack())
                        .exceptionally(getPublishErrorHandler(record, true)));
            } else {
                sendSourceRecord(msg, record);
            }
        }

        private void sendSourceRecord(TypedMessageBuilder<T> msg, AbstractSinkRecord<T> record) {
            String partitionId = record.getPartitionId().orElseThrow();
            if (!beginSourcePublish(partitionId)) {
                record.fail();
                return;
            }
            FutureUtil.supplySafely(msg::sendAsync).thenAccept(id -> record.ack()).whenComplete((ignored, error) -> {
                if (error != null) {
                    close();
                    try {
                        getPublishErrorHandler(record, true).apply(error);
                    } finally {
                        // A connector's fail() may do nothing or throw. Either way the instance must restart.
                        sinkContext.fatal(error);
                    }
                } else {
                    synchronized (this) {
                        pendingSourcePartitions.remove(partitionId);
                        notifyAll();
                    }
                }
            });
        }

        // Block the caller of write() to avoid queuing unbounded records behind a send with no timeout.
        // Source connectors normally reach write() on the instance thread through IdentityFunction.
        // For CompletableFuture results, write() runs on JavaInstance's dedicated result executor.
        // A cumulative commit covers the whole source partition, even across destination topics.
        private synchronized boolean beginSourcePublish(String partitionId) {
            while (!closed && !pendingSourcePartitions.add(partitionId)) {
                try {
                    wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return !closed;
        }

        @Override
        public synchronized void close() {
            closed = true;
            notifyAll();
        }
    }

    public PulsarSink(PulsarClient client, PulsarSinkConfig pulsarSinkConfig, Map<String, String> properties,
                      ComponentStatsManager stats, ClassLoader functionClassLoader, ProducerCache producerCache) {
        this(client, null, pulsarSinkConfig, properties, stats, functionClassLoader, producerCache);
    }

    /**
     * @param v5ProducerFactory creates the output producers when the component's topics use the V5 client, or
     *                          {@code null} to create them with the v4 client
     */
    public PulsarSink(PulsarClient client, V5ProducerFactory v5ProducerFactory, PulsarSinkConfig pulsarSinkConfig,
                      Map<String, String> properties, ComponentStatsManager stats, ClassLoader functionClassLoader,
                      ProducerCache producerCache) {
        this.client = client;
        this.v5ProducerFactory = v5ProducerFactory;
        this.pulsarSinkConfig = pulsarSinkConfig;
        this.topicSchema = new TopicSchema(client, functionClassLoader);
        this.properties = properties;
        this.stats = stats;
        this.functionClassLoader = functionClassLoader;
        this.producerCache = producerCache;
    }

    @Override
    public void open(Map<String, Object> config, SinkContext sinkContext) throws Exception {
        log.info().attr("config", pulsarSinkConfig).log("Opening pulsar sink");

        schema = initializeSchema();
        if (schema == null) {
            log.info("Since output type is null, not creating any real sink");
            return;
        }
        producerBuilderFactory =
                new ProducerBuilderFactory(client, pulsarSinkConfig.getProducerConfig(), functionClassLoader, null);

        FunctionConfig.ProcessingGuarantees processingGuarantees = this.pulsarSinkConfig.getProcessingGuarantees();
        switch (processingGuarantees) {
            case ATMOST_ONCE:
                this.pulsarSinkProcessor = new PulsarSinkAtMostOnceProcessor();
                break;
            case ATLEAST_ONCE:
                this.pulsarSinkProcessor = new PulsarSinkAtLeastOnceProcessor();
                break;
            case EFFECTIVELY_ONCE:
                this.sinkContext = sinkContext;
                this.pulsarSinkProcessor = new PulsarSinkEffectivelyOnceProcessor();
                break;
            case MANUAL:
                this.pulsarSinkProcessor = new PulsarSinkManualProcessor();
                break;
        }
    }

    @Override
    public void write(Record<T> record) {
        AbstractSinkRecord<T> sinkRecord = (AbstractSinkRecord<T>) record;
        Optional<Long> deliverAtTime = record.getDeliverAtTime();
        if (deliverAtTime.isPresent() && deliverAtTime.get() < 0) {
            stats.incrSinkExceptions(new IllegalArgumentException("Record delivery time must be non-negative"));
            // Throwing a validation exception from write would terminate the instance loop.
            sinkRecord.fail();
            return;
        }
        TypedMessageBuilder<T> msg = pulsarSinkProcessor.newMessage(sinkRecord);
        deliverAtTime.ifPresent(msg::deliverAt);

        if (record.getKey().isPresent() && !(record.getSchema() instanceof KeyValueSchema
                && ((KeyValueSchema) record.getSchema()).getKeyValueEncodingType() == KeyValueEncodingType.SEPARATED)) {
            msg.key(record.getKey().get());
        }

        msg.value(record.getValue());

        if (!record.getProperties().isEmpty()
            && (sinkRecord.shouldAlwaysSetMessageProperties() || pulsarSinkConfig.isForwardSourceMessageProperty())) {
            msg.properties(record.getProperties());
        }

        if (sinkRecord.getSourceRecord() instanceof PulsarRecord) {
            @SuppressWarnings("unchecked")
            PulsarRecord<T> pulsarRecord = (PulsarRecord<T>) sinkRecord.getSourceRecord();
            // forward user properties to sink-topic
            msg.property("__pfn_input_topic__", pulsarRecord.getTopicName().get())
                    .property("__pfn_input_msg_id__",
                            new String(Base64.getEncoder().encode(pulsarRecord.getMessageId().toByteArray()),
                                    StandardCharsets.UTF_8));
        } else {
            // It is coming from some source
            Optional<Long> eventTime = sinkRecord.getSourceRecord().getEventTime();
            eventTime.ifPresent(msg::eventTime);
        }

        pulsarSinkProcessor.sendOutputMessage(msg, sinkRecord);
    }

    @Override
    public void close() throws Exception {
        if (this.pulsarSinkProcessor != null) {
            this.pulsarSinkProcessor.close();
        }
    }

    Producer<T> createProducer(String topicName, Schema<T> schema, String producerName) {
        return createProducer(topicName, schema, producerName, false);
    }

    Producer<T> createProducer(String topicName, Schema<T> schema, String producerName,
                               boolean disableBatchingForOrderedOutput) {
        Schema<T> schemaToUse = schema != null ? schema : this.schema;
        try {
            log.info()
                    .attr("producerName", producerName)
                    .attr("topic", topicName)
                    .attr("schema", schemaToUse)
                    .log("Initializing producer");
            if (v5ProducerFactory != null) {
                return v5ProducerFactory.createProducer(topicName, schemaToUse, producerName, properties);
            }
            ProducerBuilder<T> builder = producerBuilderFactory.createProducerBuilder(topicName, schemaToUse,
                    producerName);
            if (disableBatchingForOrderedOutput && pulsarSinkConfig.getProcessingGuarantees()
                    == FunctionConfig.ProcessingGuarantees.EFFECTIVELY_ONCE) {
                // Ordered function output has only one send per input partition outstanding, so a batch cannot fill.
                builder.enableBatching(false);
            }
            return builder.properties(properties).create();
        } catch (PulsarClientException e) {
            throw new RuntimeException("Failed to create Producer for topic " + topicName
                    + " producerName " + producerName + " schema " + schemaToUse, e);
        }
    }

    @SuppressWarnings("unchecked")
    @VisibleForTesting
    Schema<T> initializeSchema() throws ClassNotFoundException {
        if (StringUtils.isEmpty(this.pulsarSinkConfig.getTypeClassName())) {
            return (Schema<T>) Schema.BYTES;
        }

        Class<?> typeArg = Reflections.loadClass(this.pulsarSinkConfig.getTypeClassName(), functionClassLoader);
        if (Void.class.equals(typeArg)) {
            // return type is 'void', so there's no schema to check
            return null;
        }
        ConsumerConfig consumerConfig = new ConsumerConfig();
        consumerConfig.setSchemaProperties(pulsarSinkConfig.getSchemaProperties());
        if (!StringUtils.isEmpty(pulsarSinkConfig.getSchemaType())) {
            if (GenericRecord.class.isAssignableFrom(typeArg)) {
                consumerConfig.setSchemaType(SchemaType.AUTO_CONSUME.toString());
                SchemaType configuredSchemaType = SchemaType.valueOf(pulsarSinkConfig.getSchemaType());
                if (SchemaType.AUTO_CONSUME != configuredSchemaType) {
                    log.info()
                            .attr("configuredSchemaType", configuredSchemaType)
                            .attr("overwrittenSchemaType", SchemaType.AUTO_CONSUME)
                            .log("The configured schema type is not able to write GenericRecords,"
                                    + " overwriting the schema type");
                }
            } else {
                consumerConfig.setSchemaType(pulsarSinkConfig.getSchemaType());
            }
            return (Schema<T>) topicSchema.getSchema(pulsarSinkConfig.getTopic(), typeArg,
                    consumerConfig, false);
        } else {
            consumerConfig.setSchemaType(pulsarSinkConfig.getSerdeClassName());
            return (Schema<T>) topicSchema.getSchema(pulsarSinkConfig.getTopic(), typeArg,
                    consumerConfig, false, functionClassLoader);
        }
    }


}
