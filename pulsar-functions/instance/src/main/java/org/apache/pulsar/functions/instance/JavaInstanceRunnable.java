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
package org.apache.pulsar.functions.instance;

import static org.apache.pulsar.functions.utils.FunctionCommon.convertFromFunctionDetailsSubscriptionPosition;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationConfig;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.deser.BeanDeserializer;
import com.google.common.annotations.VisibleForTesting;
import com.scurrilous.circe.checksum.Crc32cIntChecksum;
import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import lombok.CustomLog;
import lombok.Getter;
import lombok.SneakyThrows;
import net.jodah.typetools.TypeResolver;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.ThreadContext;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.schema.GenericObject;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.api.schema.SchemaDefinition;
import org.apache.pulsar.client.api.v5.config.CompressionType;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.client.impl.schema.AvroSchema;
import org.apache.pulsar.client.impl.schema.JSONSchema;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaImpl;
import org.apache.pulsar.client.impl.schema.ProtobufNativeSchema;
import org.apache.pulsar.client.impl.schema.ProtobufSchema;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.ProducerConfig;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.common.util.Reflections;
import org.apache.pulsar.functions.api.Function;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.api.StateStore;
import org.apache.pulsar.functions.api.StateStoreContext;
import org.apache.pulsar.functions.api.utils.IdentityFunction;
import org.apache.pulsar.functions.instance.state.BKStateStoreProviderImpl;
import org.apache.pulsar.functions.instance.state.InstanceStateManager;
import org.apache.pulsar.functions.instance.state.StateManager;
import org.apache.pulsar.functions.instance.state.StateStoreContextImpl;
import org.apache.pulsar.functions.instance.state.StateStoreProvider;
import org.apache.pulsar.functions.instance.stats.ComponentStatsManager;
import org.apache.pulsar.functions.instance.stats.FunctionCollectorRegistry;
import org.apache.pulsar.functions.instance.v5.LazyPulsarClientV5;
import org.apache.pulsar.functions.instance.v5.V5ProducerFactory;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionStatus;
import org.apache.pulsar.functions.proto.MetricsData;
import org.apache.pulsar.functions.proto.ProcessingGuarantees;
import org.apache.pulsar.functions.proto.ProducerSpec;
import org.apache.pulsar.functions.proto.SinkSpec;
import org.apache.pulsar.functions.proto.SourceSpec;
import org.apache.pulsar.functions.secretsprovider.SecretsProvider;
import org.apache.pulsar.functions.sink.PulsarSink;
import org.apache.pulsar.functions.sink.PulsarSinkConfig;
import org.apache.pulsar.functions.sink.PulsarSinkDisable;
import org.apache.pulsar.functions.source.MultiConsumerPulsarSource;
import org.apache.pulsar.functions.source.MultiConsumerPulsarSourceConfig;
import org.apache.pulsar.functions.source.PulsarRecord;
import org.apache.pulsar.functions.source.PulsarSource;
import org.apache.pulsar.functions.source.PulsarSourceConfig;
import org.apache.pulsar.functions.source.SingleConsumerPulsarSource;
import org.apache.pulsar.functions.source.SingleConsumerPulsarSourceConfig;
import org.apache.pulsar.functions.source.V5PulsarSource;
import org.apache.pulsar.functions.source.batch.BatchSourceExecutor;
import org.apache.pulsar.functions.utils.BatchingUtils;
import org.apache.pulsar.functions.utils.ClientApiResolver;
import org.apache.pulsar.functions.utils.CryptoUtils;
import org.apache.pulsar.functions.utils.FunctionCommon;
import org.apache.pulsar.functions.utils.MessagePayloadProcessorUtils;
import org.apache.pulsar.functions.utils.io.ConnectorUtils;
import org.apache.pulsar.functions.windowing.WindowFunctionExecutor;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.Source;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A function container implemented using java thread.
 */
@CustomLog
public class JavaInstanceRunnable implements AutoCloseable, Runnable {

    // How long the close waits for the log topic's appender to receive the events logged before it
    private static final long LOG_TOPIC_DRAIN_TIMEOUT_MS = 5000;

    private final InstanceConfig instanceConfig;

    // input topic consumer & output topic producer
    private final ClientBuilder clientBuilder;
    private final PulsarClientImpl client;
    private final LazyPulsarClientV5 clientV5;
    private final PulsarAdmin pulsarAdmin;

    private LogAppender logAppender;

    // provide tables for storing states
    private final String stateStorageImplClass;
    private final String stateStorageServiceUrl;
    private StateStoreProvider stateStoreProvider;
    private StateManager stateManager;

    private JavaInstance javaInstance;
    @Getter
    private volatile Throwable deathException;

    // set by requestStop(): the instance thread exits before its next read
    private volatile boolean stopRequested;
    // held by requestStop() while it sets stopRequested and interrupts the instance thread
    private final Object stopLock = new Object();

    // function stats
    private ComponentStatsManager stats;

    // Pulsar client API for the component's own topics, resolved in setup()
    private FunctionDetails.ClientApi clientApi;

    private Record<?> currentRecord;

    @SuppressWarnings("rawtypes")
    private Source source;
    @SuppressWarnings("rawtypes")
    private Sink sink;

    private final SecretsProvider secretsProvider;

    private FunctionCollectorRegistry collectorRegistry;
    private final String[] metricsLabels;

    private InstanceCache instanceCache;

    private final FunctionDetails.ComponentType componentType;

    private final Map<String, String> properties;

    private final ClassLoader instanceClassLoader;
    private final ClassLoader componentClassLoader;
    private final ClassLoader functionClassLoader;

    // a flog to determine if member variables have been initialized as part of setup().
    // used for out of band API calls like operations involving stats
    private transient boolean isInitialized = false;

    // a read write lock for stats operations
    private final ReadWriteLock statsLock = new ReentrantReadWriteLock();

    private Class<?> sinkTypeArg;
    private final AtomicReference<Schema<?>> sinkSchema = new AtomicReference<>();
    private SinkSchemaInfoProvider sinkSchemaInfoProvider = null;

    private final ProducerCache producerCache = new ProducerCache();

    public JavaInstanceRunnable(InstanceConfig instanceConfig,
                                ClientBuilder clientBuilder,
                                PulsarClient pulsarClient,
                                PulsarAdmin pulsarAdmin,
                                String stateStorageImplClass,
                                String stateStorageServiceUrl,
                                SecretsProvider secretsProvider,
                                FunctionCollectorRegistry collectorRegistry,
                                ClassLoader componentClassLoader,
                                ClassLoader transformFunctionClassLoader) throws PulsarClientException {
        this(instanceConfig, clientBuilder, pulsarClient, null, pulsarAdmin, stateStorageImplClass,
                stateStorageServiceUrl, secretsProvider, collectorRegistry, componentClassLoader,
                transformFunctionClassLoader);
    }

    /**
     * @param clientV5 the runtime's V5 client, created on first use, or {@code null} if the runtime has none
     */
    public JavaInstanceRunnable(InstanceConfig instanceConfig,
                                ClientBuilder clientBuilder,
                                PulsarClient pulsarClient,
                                LazyPulsarClientV5 clientV5,
                                PulsarAdmin pulsarAdmin,
                                String stateStorageImplClass,
                                String stateStorageServiceUrl,
                                SecretsProvider secretsProvider,
                                FunctionCollectorRegistry collectorRegistry,
                                ClassLoader componentClassLoader,
                                ClassLoader transformFunctionClassLoader) throws PulsarClientException {
        this.instanceConfig = instanceConfig;
        this.clientBuilder = clientBuilder;
        this.client = (PulsarClientImpl) pulsarClient;
        this.clientV5 = clientV5;
        this.pulsarAdmin = pulsarAdmin;
        this.stateStorageImplClass = stateStorageImplClass;
        this.stateStorageServiceUrl = stateStorageServiceUrl;
        this.secretsProvider = secretsProvider;
        this.componentClassLoader = componentClassLoader;
        this.functionClassLoader = transformFunctionClassLoader != null
            ? transformFunctionClassLoader
            : componentClassLoader;
        this.metricsLabels = new String[]{
                instanceConfig.getFunctionDetails().getTenant(),
                String.format("%s/%s", instanceConfig.getFunctionDetails().getTenant(),
                        instanceConfig.getFunctionDetails().getNamespace()),
                instanceConfig.getFunctionDetails().getName(),
                String.valueOf(instanceConfig.getInstanceId()),
                instanceConfig.getClusterName(),
                FunctionCommon.getFullyQualifiedName(instanceConfig.getFunctionDetails())
        };

        this.componentType = InstanceUtils.calculateSubjectType(instanceConfig.getFunctionDetails());

        this.properties = InstanceUtils.getProperties(this.componentType,
                FunctionCommon.getFullyQualifiedName(instanceConfig.getFunctionDetails()),
                this.instanceConfig.getInstanceId());

        // Declare function local collector registry so that it will not clash with other function instances'
        // metrics collection especially in threaded mode
        // In process mode the JavaInstanceMain will declare a CollectorRegistry and pass it down
        this.collectorRegistry = collectorRegistry;

        this.instanceClassLoader = Thread.currentThread().getContextClassLoader();
    }

    /**
     * NOTE: this method should be called in the instance thread, in order to make class loading work.
     */
    private synchronized void setup() throws Exception {

        this.instanceCache = InstanceCache.getInstanceCache();

        if (this.collectorRegistry == null) {
            this.collectorRegistry = FunctionCollectorRegistry.getDefaultImplementation();
        }
        this.stats = ComponentStatsManager.getStatsManager(this.collectorRegistry, this.metricsLabels,
                this.instanceCache.getScheduledExecutorService(),
                this.componentType);

        // initialize the thread context
        ThreadContext.put("function", FunctionCommon.getFullyQualifiedName(instanceConfig.getFunctionDetails()));
        ThreadContext.put("functionname", instanceConfig.getFunctionDetails().getName());
        ThreadContext.put("instance", instanceConfig.getInstanceName());

        log.info()
                .attr("function", instanceConfig.getFunctionDetails().getName())
                .attr("details", instanceConfig.getFunctionDetails())
                .log("Starting Java Instance");

        // The worker validates this when the component is submitted; resolving it again also covers
        // function details that did not come through the worker, such as LocalRunner configurations.
        this.clientApi = ClientApiResolver.resolve(instanceConfig.getFunctionDetails());
        if (usesClientV5() && clientV5 == null) {
            throw new IllegalStateException("The component uses the V5 client, but the runtime has none");
        }

        Object object;
        if (instanceConfig.getFunctionDetails().getClassName()
                .equals(WindowFunctionExecutor.class.getName())) {
            object = Reflections.createInstance(
                    instanceConfig.getFunctionDetails().getClassName(),
                    instanceClassLoader);
        } else {
            object = Reflections.createInstance(
                    instanceConfig.getFunctionDetails().getClassName(),
                    functionClassLoader);
        }


        if (!(object instanceof Function) && !(object instanceof java.util.function.Function)) {
            throw new RuntimeException("User class must either be Function or java.util.Function");
        }

        // start the state table
        setupStateStore();

        ContextImpl contextImpl = setupContext();

        // start the output producer
        setupOutput(contextImpl);
        // start the input consumer
        setupInput(contextImpl);
        // start any log topic handler
        setupLogHandler();

        if (!(object instanceof IdentityFunction) && !(sink instanceof PulsarSink)) {
            sinkSchemaInfoProvider = new SinkSchemaInfoProvider();
        }

        javaInstance = new JavaInstance(contextImpl, object, instanceConfig);
        try {
            Thread.currentThread().setContextClassLoader(functionClassLoader);
            javaInstance.initialize();
        } finally {
            Thread.currentThread().setContextClassLoader(instanceClassLoader);
        }
        // to signal member variables are initialized
        isInitialized = true;
    }

    /**
     * The V5 consumer name of this instance. A stream subscription identifies the members of its consumer group
     * by name, and a second consumer with the same name would join the first one's session, so every start of an
     * instance uses a new name. The component and instance id make it readable; the random suffix makes it unique.
     */
    private String v5ConsumerName() {
        FunctionDetails details = instanceConfig.getFunctionDetails();
        return String.format("%s-%s-%s-%d-%s", details.getTenant(), details.getNamespace(), details.getName(),
                instanceConfig.getInstanceId(), UUID.randomUUID().toString().substring(0, 8));
    }

    private boolean usesClientV5() {
        return clientApi == FunctionDetails.ClientApi.V5;
    }

    ContextImpl setupContext() throws PulsarClientException {
        Logger instanceLog = LoggerFactory.getILoggerFactory().getLogger(
                "function-" + instanceConfig.getFunctionDetails().getName());
        Thread currentThread = Thread.currentThread();
        ClassLoader clsLoader = currentThread.getContextClassLoader();
        Consumer<Throwable> fatalHandler = throwable -> {
            this.deathException = throwable;
            currentThread.interrupt();
        };
        try {
            Thread.currentThread().setContextClassLoader(functionClassLoader);
            return new ContextImpl(instanceConfig, instanceLog, client, clientV5, usesClientV5(),
                secretsProvider,
                collectorRegistry, metricsLabels, this.componentType, this.stats, stateManager,
                pulsarAdmin, clientBuilder, fatalHandler, producerCache);
        } finally {
            Thread.currentThread().setContextClassLoader(clsLoader);
        }
    }

    public interface AsyncResultConsumer {
        void accept(Record<?> record, JavaExecutionResult javaExecutionResult) throws Exception;
    }

    /**
     * The core logic that initialize the instance thread and executes the function.
     */
    @Override
    public void run() {
        try {
            setup();

            Thread currentThread = Thread.currentThread();
            Consumer<Throwable> asyncErrorHandler = throwable -> currentThread.interrupt();
            AsyncResultConsumer asyncResultConsumer = this::handleResult;

            Semaphore pending = new Semaphore(instanceConfig.getMaxPendingAsyncRequests());
            while (!stopRequested) {
                currentRecord = readInput();
                acquirePendingPermit(currentRecord, pending);

                // increment number of records received from source
                stats.incrTotalReceived();

                @SuppressWarnings("deprecation")
                boolean atMostOnceAutoAck = instanceConfig.getFunctionDetails().getProcessingGuarantees()
                        == ProcessingGuarantees.ATMOST_ONCE
                        && instanceConfig.getFunctionDetails().isAutoAck();
                if (atMostOnceAutoAck) {
                    currentRecord.ack();
                }

                JavaExecutionResult result;

                // set last invocation time
                stats.setLastInvocation(System.currentTimeMillis());


                // process the message
                Thread.currentThread().setContextClassLoader(functionClassLoader);
                result = javaInstance.handleMessage(
                        currentRecord,
                        currentRecord.getValue(),
                        asyncResultConsumer,
                        asyncErrorHandler);
                Thread.currentThread().setContextClassLoader(instanceClassLoader);

                if (result != null) {
                    // process the synchronous results
                    handleResult(currentRecord, result);
                }

                if (deathException != null) {
                    // Ideally the current java instance thread will be interrupted when the deathException is set.
                    // But if the CompletableFuture returned by the Pulsar Function is completed exceptionally(the
                    // function has invoked the fatal method) before being put into the JavaInstance
                    // .pendingAsyncRequests, the interrupted exception may be thrown when putting this future to
                    // JavaInstance.pendingAsyncRequests. The interrupted exception would be caught by the JavaInstance
                    // and be skipped.
                    // Therefore, we need to handle this case by checking the deathException here and rethrow it.
                    throw deathException;
                }
            }
        } catch (Throwable t) {
            if (deathException != null) {
                log.error()
                    .attr("instanceId", FunctionCommon.getFullyQualifiedInstanceId(
                            instanceConfig.getFunctionDetails().getTenant(),
                            instanceConfig.getFunctionDetails().getNamespace(),
                            instanceConfig.getFunctionDetails().getName(),
                            instanceConfig.getInstanceId()))
                    .exception(deathException)
                    .log("Fatal exception occurred in the instance");
            } else {
                log.error()
                        .attr("instanceId", FunctionCommon.getFullyQualifiedInstanceId(
                                instanceConfig.getFunctionDetails().getTenant(),
                                instanceConfig.getFunctionDetails().getNamespace(),
                                instanceConfig.getFunctionDetails().getName(),
                                instanceConfig.getInstanceId()))
                        .exception(t)
                        .log("Uncaught exception in Java Instance");
                deathException = t;
            }
            if (stats != null) {
                stats.incrSysExceptions(deathException);
            }
        } finally {
            // clear possible thread interrupted state so that closing can be handled gracefully. The loop also ends
            // on a stop request without consuming the stop's interrupt; the lock waits until requestStop() has
            // delivered it, so that it can't arrive after this point
            synchronized (stopLock) {
                Thread.interrupted();
            }
            log.info("Closing instance");
            close();
        }
    }

    private void setupStateStore() throws Exception {
        this.stateManager = new InstanceStateManager();

        if (null == stateStorageServiceUrl) {
            stateStoreProvider = StateStoreProvider.NULL;
        } else {
            stateStoreProvider = getStateStoreProvider();
            Map<String, Object> stateStoreProviderConfig = new HashMap<>();
            stateStoreProviderConfig.put(BKStateStoreProviderImpl.STATE_STORAGE_SERVICE_URL, stateStorageServiceUrl);
            stateStoreProvider.init(stateStoreProviderConfig);

            StateStore store = stateStoreProvider.getStateStore(
                instanceConfig.getFunctionDetails().getTenant(),
                instanceConfig.getFunctionDetails().getNamespace(),
                instanceConfig.getFunctionDetails().getName()
            );
            StateStoreContext context = new StateStoreContextImpl();
            store.init(context);

            stateManager.registerStore(store);
        }
    }

    private StateStoreProvider getStateStoreProvider() throws Exception {
        if (stateStorageImplClass == null) {
            return new BKStateStoreProviderImpl();
        } else {
            return (StateStoreProvider) Class.forName(stateStorageImplClass).getConstructor().newInstance();
        }
    }

    @VisibleForTesting
    @SuppressWarnings("deprecation")
    void handleResult(Record<?> srcRecord, JavaExecutionResult result) throws Exception {
        if (result.getUserException() != null) {
            Throwable t = result.getUserException();
            log.warn()
                    .attr("record", srcRecord)
                    .exception(t)
                    .log("Encountered exception when processing message");
            stats.incrUserExceptions(t);
            srcRecord.fail();
        } else {
            if (result.getResult() != null) {
                sendOutputMessage(srcRecord, result.getResult());
            } else {
                FunctionDetails functionDetails =
                        instanceConfig.getFunctionDetails();
                // When function return null, needs to be acked directly.
                if (functionDetails.getProcessingGuarantees()
                        != ProcessingGuarantees.MANUAL) {
                    // This condition has been automatically acked.
                    // After waiting to remove the autoAck configuration,can be removing the judgment condition.
                    if (!functionDetails.isAutoAck() || functionDetails.getProcessingGuarantees()
                            != ProcessingGuarantees.ATMOST_ONCE) {
                        srcRecord.ack();
                    }
                }
            }
            // increment total successfully processed
            stats.incrTotalProcessedSuccessfully();
        }
        // handle endTime here
        stats.processTimeEnd(result.getStartTime());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void sendOutputMessage(Record srcRecord, Object output) throws Exception {
        if (componentType == FunctionDetails.ComponentType.SINK) {
            Thread.currentThread().setContextClassLoader(componentClassLoader);
        }
        AbstractSinkRecord<?> sinkRecord;
        if (output instanceof Record) {
            Record record = (Record) output;
            if (sinkSchemaInfoProvider != null) {
                // Function and Sink coupled together so we need to encode with the Function Schema
                // and decode with the Sink schema
                sinkRecord = encodeWithRecordSchemaAndDecodeWithSinkSchema(srcRecord, record);
            } else {
                sinkRecord = new OutputRecordSinkRecord<>(srcRecord, record);
            }
        } else {
            sinkRecord = new SinkRecord<>(srcRecord, output);
        }
        try {
            this.sink.write(sinkRecord);
        } catch (Exception e) {
            log.info().exception(e).log("Encountered exception in sink write");
            stats.incrSinkExceptions(e);
            // fail the source record
            srcRecord.fail();
            throw e;
        } finally {
            Thread.currentThread().setContextClassLoader(instanceClassLoader);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private OutputRecordSinkRecord<?> encodeWithRecordSchemaAndDecodeWithSinkSchema(
            Record<?> srcRecord, Record<?> record) {
        AbstractSinkRecord<?> sinkRecord;
        Schema encodingSchema = record.getSchema();
        boolean isKeyValueSeparated = false;
        if (encodingSchema instanceof KeyValueSchema) {
            KeyValueSchema<?, ?> kvSchema = (KeyValueSchema<?, ?>) encodingSchema;
            // If the encoding is SEPARATED, it's easier to encode/decode with INLINE
            // and rebuild the SEPARATED KeyValueSchema after decoding
            if (kvSchema.getKeyValueEncodingType() == KeyValueEncodingType.SEPARATED) {
                encodingSchema = KeyValueSchemaImpl.of(kvSchema.getKeySchema(), kvSchema.getValueSchema());
                isKeyValueSeparated = true;
            }
        }
        byte[] encoded = encodingSchema.encode(record.getValue());

        if (sinkSchema.get() == null) {
            Schema<?> schema = getSinkSchema(record, sinkTypeArg);
            schema.setSchemaInfoProvider(sinkSchemaInfoProvider);
            sinkSchema.compareAndSet(null, schema);
        }
        Schema<?> schema = sinkSchema.get();
        SchemaVersion schemaVersion = sinkSchemaInfoProvider.addSchemaIfNeeded(encodingSchema);
        final byte[] schemaVersionBytes = schemaVersion.bytes();
        Object decoded = schema.decode(encoded, schemaVersionBytes);

        if (schema instanceof AutoConsumeSchema) {
            schema = ((AutoConsumeSchema) schema).getInternalSchema(schemaVersionBytes);
        }

        final Schema<?> finalSchema;
        if (isKeyValueSeparated && schema instanceof KeyValueSchema) {
            KeyValueSchema<?, ?> kvSchema = (KeyValueSchema<?, ?>) schema;
            finalSchema = KeyValueSchemaImpl.of(kvSchema.getKeySchema(), kvSchema.getValueSchema(),
                KeyValueEncodingType.SEPARATED);
        } else {
            finalSchema = schema;
        }
        return new OutputRecordSinkRecord(srcRecord, record, decoded, finalSchema);
    }

    @VisibleForTesting
    static void acquirePendingPermit(Record<?> record, Semaphore pending) throws InterruptedException {
        // Filtered results also wait for earlier records, even when there is no output producer.
        if (record instanceof PulsarRecord<?> input && input.getCompletion() != null) {
            pending.acquire();
            input.getCompletion().whenComplete((ignored, error) -> pending.release());
        }
    }

    private Record<?> readInput() throws Exception {
        Record<?> record;
        if (componentType == FunctionDetails.ComponentType.SOURCE) {
            Thread.currentThread().setContextClassLoader(componentClassLoader);
        }
        try {
            record = this.source.read();
        } catch (Exception e) {
            if (stats != null) {
                stats.incrSourceExceptions(e);
            }
            log.error().exception(e).log("Encountered exception in source read");
            throw e;
        } finally {
            Thread.currentThread().setContextClassLoader(instanceClassLoader);
        }

        // check record is valid
        if (record == null) {
            throw new IllegalArgumentException("The record returned by the source cannot be null");
        }
        // Eagerly access the value here so a malformed/poison message surfaces with enough
        // context (message id, topic, key, schema version) to be located and skipped, instead
        // of bubbling up as an opaque crash that names no message.
        try {
            if (record.getValue() == null) {
                throw new IllegalArgumentException("The value in the record returned by the source cannot be null");
            }
        } catch (Exception e) {
            logInputValueDecodeFailure(record, e);
            throw e;
        }
        return record;
    }

    private void logInputValueDecodeFailure(Record<?> record, Exception e) {
        log.warn()
                .attr("topic", record.getTopicName().orElse(null))
                .attr("messageId", record.getMessage().map(m -> String.valueOf(m.getMessageId())).orElse(null))
                .attr("partitionKey", record.getKey().orElse(null))
                .attr("schemaVersion", record.getMessage()
                        .map(Message::getSchemaVersion)
                        .map(sv -> HexFormat.of().formatHex(sv))
                        .orElse(null))
                .exception(e)
                .log("Failed to decode the value of the input message; the message cannot be processed");
    }

    /**
     * Tells the instance thread to stop: it exits before reading the next record, and the interrupt wakes it from a
     * blocking call. The interrupt alone is not enough: code that runs on the thread can clear it (Netty's
     * {@code HashedWheelTimer.start()} swallows it when the setup schedules the client's first timeout), and the
     * thread would then block in the source's read until the caller gives up waiting.
     *
     * @param instanceThread the thread that runs this instance
     */
    public void requestStop(Thread instanceThread) {
        synchronized (stopLock) {
            stopRequested = true;
            instanceThread.interrupt();
        }
    }

    /**
     * NOTE: this method is be synchronized because it is potentially called by two different places
     *       one inside the run/finally clause and one inside the ThreadRuntime::stop.
     */
    @Override
    public synchronized void close() {

        isInitialized = false;

        if (stats != null) {
            stats.close();
            stats = null;
        }

        if (source != null) {
            if (componentType == FunctionDetails.ComponentType.SOURCE) {
                Thread.currentThread().setContextClassLoader(componentClassLoader);
            }
            try {
                source.close();
            } catch (Throwable e) {
                log.error()
                        .attr("className", instanceConfig.getFunctionDetails().getSource().getClassName())
                        .exception(e)
                        .log("Failed to close source");
            } finally {
                Thread.currentThread().setContextClassLoader(instanceClassLoader);
            }
            source = null;
        }

        if (sink != null) {
            if (componentType == FunctionDetails.ComponentType.SINK) {
                Thread.currentThread().setContextClassLoader(componentClassLoader);
            }
            try {
                sink.close();
            } catch (Throwable e) {
                log.error()
                        .attr("className", instanceConfig.getFunctionDetails().getSource().getClassName())
                        .exception(e)
                        .log("Failed to close sink");
            } finally {
                Thread.currentThread().setContextClassLoader(instanceClassLoader);
            }
            sink = null;
        }

        if (null != javaInstance) {
            try {
                Thread.currentThread().setContextClassLoader(functionClassLoader);
                javaInstance.close();
            } finally {
                Thread.currentThread().setContextClassLoader(instanceClassLoader);
                javaInstance = null;
            }
        }

        if (null != stateManager) {
            stateManager.close();
        }

        if (null != stateStoreProvider) {
            stateStoreProvider.close();
        }

        instanceCache = null;

        producerCache.close();

        if (logAppender != null) {
            removeLogTopicAppender(LoggerContext.getContext(), logAppender);
            removeLogTopicAppender(LoggerContext.getContext(false), logAppender);
            logAppender.stop();
            logAppender = null;
        }
    }

    public String getStatsAsString() throws IOException {
        if (isInitialized) {
            statsLock.readLock().lock();
            try {
                return stats.getStatsAsString();
            } finally {
                statsLock.readLock().unlock();
            }
        }
        return "";
    }

    @VisibleForTesting
    void setStats(ComponentStatsManager stats) {
        this.stats = stats;
    }

    public MetricsData getAndResetMetrics() {
        if (isInitialized) {
            statsLock.writeLock().lock();
            try {
                MetricsData metricsData = internalGetMetrics();
                internalResetMetrics();
                return metricsData;
            } finally {
                statsLock.writeLock().unlock();
            }
        }
        return new MetricsData();
    }

    public MetricsData getMetrics() {
        if (isInitialized) {
            statsLock.readLock().lock();
            try {
                return internalGetMetrics();
            } finally {
                statsLock.readLock().unlock();
            }
        }
        return new MetricsData();
    }

    public void resetMetrics() {
        if (isInitialized) {
            statsLock.writeLock().lock();
            try {
                internalResetMetrics();
            } finally {
                statsLock.writeLock().unlock();
            }
        }
    }

    private MetricsData internalGetMetrics() {
        MetricsData metricsData = createMetricsData();
        Map<String, Double> userMetrics = javaInstance.getMetrics();
        if (userMetrics != null) {
            userMetrics.forEach(metricsData::putUserMetrics);
        }
        return metricsData;
    }

    private void internalResetMetrics() {
            stats.reset();
            javaInstance.resetMetrics();
    }

    private MetricsData createMetricsData() {
        MetricsData metricsData = new MetricsData();
        if (stats != null) {
            metricsData.setProcessedSuccessfullyTotal((long) stats.getTotalProcessedSuccessfully());
            metricsData.setSystemExceptionsTotal((long) stats.getTotalSysExceptions());
            metricsData.setUserExceptionsTotal((long) stats.getTotalUserExceptions());
            metricsData.setReceivedTotal((long) stats.getTotalRecordsReceived());
            metricsData.setAvgProcessLatency(stats.getAvgProcessLatency());
            metricsData.setLastInvocation((long) stats.getLastInvocation());

            metricsData.setProcessedsuccessfullytotal1min((long) stats.getTotalProcessedSuccessfully1min());
            metricsData.setSystemexceptionstotal1min((long) stats.getTotalSysExceptions1min());
            metricsData.setUserexceptionstotal1min((long) stats.getTotalUserExceptions1min());
            metricsData.setReceivedtotal1min((long) stats.getTotalRecordsReceived1min());
            metricsData.setAvgprocesslatency1min(stats.getAvgProcessLatency1min());
        }

        return metricsData;
    }

    public FunctionStatus getFunctionStatus() {
        FunctionStatus functionStatus = new FunctionStatus();
        if (isInitialized) {
            statsLock.readLock().lock();
            try {
                functionStatus.setNumReceived((long) stats.getTotalRecordsReceived());
                functionStatus.setNumSuccessfullyProcessed((long) stats.getTotalProcessedSuccessfully());
                functionStatus.setNumUserExceptions((long) stats.getTotalUserExceptions());
                for (FunctionStatus.ExceptionInformation ex : stats.getLatestUserExceptions()) {
                    functionStatus.addLatestUserException()
                            .setExceptionString(ex.getExceptionString())
                            .setMsSinceEpoch(ex.getMsSinceEpoch());
                }
                functionStatus.setNumSystemExceptions((long) stats.getTotalSysExceptions());
                for (FunctionStatus.ExceptionInformation ex : stats.getLatestSystemExceptions()) {
                    functionStatus.addLatestSystemException()
                            .setExceptionString(ex.getExceptionString())
                            .setMsSinceEpoch(ex.getMsSinceEpoch());
                }
                for (FunctionStatus.ExceptionInformation ex : stats.getLatestSourceExceptions()) {
                    functionStatus.addLatestSourceException()
                            .setExceptionString(ex.getExceptionString())
                            .setMsSinceEpoch(ex.getMsSinceEpoch());
                }
                for (FunctionStatus.ExceptionInformation ex : stats.getLatestSinkExceptions()) {
                    functionStatus.addLatestSinkException()
                            .setExceptionString(ex.getExceptionString())
                            .setMsSinceEpoch(ex.getMsSinceEpoch());
                }
                functionStatus.setAverageLatency(stats.getAvgProcessLatency());
                functionStatus.setLastInvocationTime((long) stats.getLastInvocation());
            } finally {
                statsLock.readLock().unlock();
            }
        }
        return functionStatus;
    }

    private void setupLogHandler() {
        if (instanceConfig.getFunctionDetails().getLogTopic() != null
                && !instanceConfig.getFunctionDetails().getLogTopic().isEmpty()) {
            // make sure Crc32cIntChecksum class is loaded before logging starts
            // to prevent "SSE4.2 CRC32C provider initialized" appearing in log topic
            new Crc32cIntChecksum();
            String logTopic = instanceConfig.getFunctionDetails().getLogTopic();
            String fqn = FunctionCommon.getFullyQualifiedName(instanceConfig.getFunctionDetails());
            logAppender = usesClientV5()
                    ? new LogAppender(clientV5, logTopic, fqn, instanceConfig.getInstanceName())
                    : new LogAppender(client, logTopic, fqn, instanceConfig.getInstanceName());
            logAppender.start();
            setupLogTopicAppender(LoggerContext.getContext(), logAppender);
            setupLogTopicAppender(LoggerContext.getContext(false), logAppender);
        }
    }

    @VisibleForTesting
    static void setupLogTopicAppender(LoggerContext context, LogAppender logAppender) {
        Configuration config = context.getConfiguration();
        config.addAppender(logAppender);
        for (final LoggerConfig loggerConfig : config.getLoggers().values()) {
            loggerConfig.addAppender(logAppender, null, null);
        }
        config.getRootLogger().addAppender(logAppender, null, null);
        context.updateLoggers();
    }

    @VisibleForTesting
    static void removeLogTopicAppender(LoggerContext context, LogAppender logAppender) {
        // With async loggers, the events logged before the close may still be queued: let them reach the log topic
        // before the loggers stop handing events to the appender
        if (!logAppender.drain(context, LOG_TOPIC_DRAIN_TIMEOUT_MS)) {
            log.warn()
                    .attr("function", logAppender.getName())
                    .attr("timeoutMs", LOG_TOPIC_DRAIN_TIMEOUT_MS)
                    .log("Removing the log topic appender before it received every event logged before the close");
        }
        Configuration config = context.getConfiguration();
        for (final LoggerConfig loggerConfig : config.getLoggers().values()) {
            loggerConfig.removeAppender(logAppender.getName());
        }
        config.getRootLogger().removeAppender(logAppender.getName());
        context.updateLoggers();
    }

    @SuppressWarnings({"unchecked", "rawtypes", "deprecation"})
    private void setupInput(ContextImpl contextImpl) throws Exception {

        SourceSpec sourceSpec = this.instanceConfig.getFunctionDetails().getSource();
        Object object;
        // If source classname is not set, we default pulsar source
        if (sourceSpec.getClassName().isEmpty()) {
            // An overlapping count window can read a record again after its first window acknowledged and released it.
            boolean disablePooling = !usesClientV5()
                    && WindowFunctionExecutor.class.getName()
                            .equals(this.instanceConfig.getFunctionDetails().getClassName())
                    && WindowFunctionExecutor.isOverlappingCountWindow(contextImpl);
            Map<String, ConsumerConfig> topicSchema = new TreeMap<>();
            sourceSpec.forEachInputSpecs((topic, conf) -> {
                ConsumerConfig consumerConfig =
                        ConsumerConfig.builder().isRegexPattern(conf.isIsRegexPattern()).build();
                if (conf.getSchemaType() != null && !conf.getSchemaType().isEmpty()) {
                    consumerConfig.setSchemaType(conf.getSchemaType());
                } else if (conf.getSerdeClassName() != null && !conf.getSerdeClassName().isEmpty()) {
                    consumerConfig.setSerdeClassName(conf.getSerdeClassName());
                }
                Map<String, String> schemaProperties = new HashMap<>();
                conf.forEachSchemaProperties(schemaProperties::put);
                consumerConfig.setSchemaProperties(schemaProperties);
                Map<String, String> consumerProperties = new HashMap<>();
                conf.forEachConsumerProperties(consumerProperties::put);
                if (disablePooling) {
                    consumerProperties.remove("poolMessages");
                }
                consumerConfig.setConsumerProperties(consumerProperties);
                if (conf.hasReceiverQueueSize()) {
                    consumerConfig.setReceiverQueueSize(conf.getReceiverQueueSize().getValue());
                }
                if (conf.hasCryptoSpec()) {
                    consumerConfig.setCryptoConfig(CryptoUtils.convertFromSpec(conf.getCryptoSpec()));
                }
                if (conf.hasMessagePayloadProcessorSpec()) {
                    consumerConfig.setMessagePayloadProcessorConfig(
                            MessagePayloadProcessorUtils.convertFromSpec(conf.getMessagePayloadProcessorSpec()));
                }
                consumerConfig.setPoolMessages(!disablePooling && conf.isPoolMessages());

                topicSchema.put(topic, consumerConfig);
            });

            sourceSpec.forEachTopicsToSerDeClassName((topic, serde) -> {
                topicSchema.put(topic,
                        ConsumerConfig.builder()
                                .serdeClassName(serde)
                                .isRegexPattern(false)
                                .build());
            });

            if (!StringUtils.isEmpty(sourceSpec.getTopicsPattern())) {
                topicSchema.get(sourceSpec.getTopicsPattern()).setRegexPattern(true);
            }

            PulsarSourceConfig pulsarSourceConfig;
            // we can use a single consumer to read; the V5 source always takes the multi-topic config
            if (topicSchema.size() == 1 && !usesClientV5()) {
                SingleConsumerPulsarSourceConfig singleConsumerPulsarSourceConfig =
                        new SingleConsumerPulsarSourceConfig();
                Map.Entry<String, ConsumerConfig> entry = topicSchema.entrySet().iterator().next();
                singleConsumerPulsarSourceConfig.setTopic(entry.getKey());
                singleConsumerPulsarSourceConfig.setConsumerConfig(entry.getValue());
                pulsarSourceConfig = singleConsumerPulsarSourceConfig;
            } else {
                MultiConsumerPulsarSourceConfig multiConsumerPulsarSourceConfig = new MultiConsumerPulsarSourceConfig();
                multiConsumerPulsarSourceConfig.setTopicSchema(topicSchema);
                pulsarSourceConfig = multiConsumerPulsarSourceConfig;
            }

            // External connectors may cumulatively acknowledge only the last record of a batch.
            pulsarSourceConfig.setOrderFunctionResults(sink instanceof PulsarSink || sink instanceof PulsarSinkDisable);
            pulsarSourceConfig.setSubscriptionName(
                    StringUtils.isNotBlank(sourceSpec.getSubscriptionName()) ? sourceSpec.getSubscriptionName()
                            : InstanceUtils.getDefaultSubscriptionName(instanceConfig.getFunctionDetails()));
            pulsarSourceConfig.setProcessingGuarantees(
                    FunctionConfig.ProcessingGuarantees.valueOf(
                            this.instanceConfig.getFunctionDetails().getProcessingGuarantees().name()));

            pulsarSourceConfig.setSubscriptionPosition(
                    convertFromFunctionDetailsSubscriptionPosition(sourceSpec.getSubscriptionPosition())
            );

            pulsarSourceConfig.setSkipToLatest(
                sourceSpec.isSkipToLatest()
            );

            Objects.requireNonNull(contextImpl.getSubscriptionType());

            pulsarSourceConfig.setSubscriptionType(contextImpl.getSubscriptionType());

            pulsarSourceConfig.setTypeClassName(sourceSpec.getTypeClassName());

            if (sourceSpec.getTimeoutMs() > 0) {
                pulsarSourceConfig.setTimeoutMs(sourceSpec.getTimeoutMs());
            }
            if (sourceSpec.getNegativeAckRedeliveryDelayMs() > 0) {
                pulsarSourceConfig.setNegativeAckRedeliveryDelayMs(sourceSpec.getNegativeAckRedeliveryDelayMs());
            }

            if (this.instanceConfig.getFunctionDetails().hasRetryDetails()) {
                pulsarSourceConfig.setMaxMessageRetries(
                        this.instanceConfig.getFunctionDetails().getRetryDetails().getMaxMessageRetries());
                pulsarSourceConfig.setDeadLetterTopic(
                        this.instanceConfig.getFunctionDetails().getRetryDetails().getDeadLetterTopic());
            }

            // Use SingleConsumerPulsarSource if possible because
            // it will have higher performance since it is not a push source
            // that require messages to be put into an immediate queue
            if (usesClientV5()) {
                object = new V5PulsarSource<>(this.client, clientV5,
                        (MultiConsumerPulsarSourceConfig) pulsarSourceConfig, this.properties,
                        this.functionClassLoader, v5ConsumerName());
            } else if (pulsarSourceConfig instanceof SingleConsumerPulsarSourceConfig) {
                object = new SingleConsumerPulsarSource(this.client,
                        (SingleConsumerPulsarSourceConfig) pulsarSourceConfig, this.properties,
                        this.functionClassLoader);
            } else {
                object =
                        new MultiConsumerPulsarSource(this.client, (MultiConsumerPulsarSourceConfig) pulsarSourceConfig,
                                this.properties, this.functionClassLoader);
            }
        } else {

            // check if source is a batch source
            if (sourceSpec.getClassName().equals(BatchSourceExecutor.class.getName())) {
                object = Reflections.createInstance(
                  sourceSpec.getClassName(),
                  this.instanceClassLoader);
            } else {
                object = Reflections.createInstance(
                  sourceSpec.getClassName(),
                  this.componentClassLoader);
            }
        }

        Class<?>[] typeArgs;
        if (object instanceof Source) {
            typeArgs = TypeResolver.resolveRawArguments(Source.class, object.getClass());
            assert typeArgs.length > 0;
        } else {
            throw new RuntimeException("Source does not implement correct interface");
        }
        this.source = (Source<?>) object;

        if (componentType == FunctionDetails.ComponentType.SOURCE) {
            Thread.currentThread().setContextClassLoader(this.componentClassLoader);
        }
        try {
            this.source.open(augmentAndFilterConnectorConfig(sourceSpec.getConfigs()), contextImpl);
            if (this.source instanceof PulsarSource) {
                contextImpl.setInputConsumers(((PulsarSource) this.source).getInputConsumers());
            }
        } catch (Exception e) {
            log.error().exception(e).log("Source open produced uncaught exception");
            throw e;
        } finally {
            Thread.currentThread().setContextClassLoader(this.instanceClassLoader);
        }
    }

    /**
     * Recursively interpolate configured secrets into the config map by calling
     * {@link SecretsProvider#interpolateSecretForValue(String)}.
     * @param secretsProvider - the secrets provider that will convert secret's values into config values.
     * @param configs - the connector configuration map, which will be mutated.
     */
    @SuppressWarnings("unchecked")
    private static void interpolateSecretsIntoConfigs(SecretsProvider secretsProvider,
                                                      Map<String, Object> configs) {
        for (Map.Entry<String, Object> entry : configs.entrySet()) {
            Object value = entry.getValue();
            if (value instanceof String) {
                String updatedValue = secretsProvider.interpolateSecretForValue((String) value);
                if (updatedValue != null) {
                    entry.setValue(updatedValue);
                }
            } else if (value instanceof Map) {
                interpolateSecretsIntoConfigs(secretsProvider, (Map<String, Object>) value);
            }
        }
    }

    private Map<String, Object> augmentAndFilterConnectorConfig(String connectorConfigs) throws IOException {
        return augmentAndFilterConnectorConfig(connectorConfigs, instanceConfig, secretsProvider,
                componentClassLoader, componentType);
    }

    static Map<String, Object> augmentAndFilterConnectorConfig(String connectorConfigs,
                                                               InstanceConfig instanceConfig,
                                                               SecretsProvider secretsProvider,
                                                               ClassLoader componentClassLoader,
                                                               FunctionDetails.ComponentType componentType)
            throws IOException {
        final Map<String, Object> config = connectorConfigs.isEmpty() ? new HashMap<>() : ObjectMapperFactory
                .getMapper()
                .reader()
                .forType(new TypeReference<Map<String, Object>>() {})
                .readValue(connectorConfigs);
        if (componentType != FunctionDetails.ComponentType.SINK
                && componentType != FunctionDetails.ComponentType.SOURCE) {
            return config;
        }

        interpolateSecretsIntoConfigs(secretsProvider, config);

        if (instanceConfig.isIgnoreUnknownConfigFields() && componentClassLoader instanceof NarClassLoader) {
            final String configClassName;
            if (componentType == FunctionDetails.ComponentType.SOURCE) {
                configClassName = ConnectorUtils
                        .getConnectorDefinition((NarClassLoader) componentClassLoader).getSourceConfigClass();
            } else {
                configClassName =  ConnectorUtils
                        .getConnectorDefinition((NarClassLoader) componentClassLoader).getSinkConfigClass();
            }
            if (configClassName != null) {

                Class<?> configClass;
                try {
                    configClass = Class.forName(configClassName,
                            true, Thread.currentThread().getContextClassLoader());
                } catch (ClassNotFoundException e) {
                    throw new RuntimeException("Config class not found: " + configClassName, e);
                }
                final List<String> allFields = BeanPropertiesReader.getBeanProperties(configClass);

                for (String s : config.keySet()) {
                    if (!allFields.contains(s)) {
                        log.error()
                                .attr("field", s)
                                .attr("componentType", componentType)
                                .attr("configClass", configClass)
                                .log("Field not defined in the configuration,"
                                        + " the field will be ignored");
                        config.remove(s);
                    }
                }
            }
        }
        return config;
    }

    static final class BeanPropertiesReader {

        private static final MapperBeanReader reader = new MapperBeanReader();

        private static final class MapperBeanReader extends ObjectMapper {
            @SneakyThrows
            List<String> getBeanProperties(Class<?> valueType) {
                final JsonParser parser = ObjectMapperFactory
                        .getMapper()
                        .getObjectMapper()
                        .createParser("");
                DeserializationConfig config = getDeserializationConfig();
                DeserializationContext ctxt = createDeserializationContext(parser, config);
                BeanDeserializer deser = (BeanDeserializer)
                        _findRootDeserializer(ctxt, _typeFactory.constructType(valueType));
                List<String> list = new ArrayList<>();
                deser.properties().forEachRemaining(p -> list.add(p.getName()));
                return list;
            }
        }

        static List<String> getBeanProperties(Class<?> valueType) {
            return reader.getBeanProperties(valueType);
        }
    }


    @SuppressWarnings({"unchecked", "rawtypes"})
    private void setupOutput(ContextImpl contextImpl) throws Exception {

        SinkSpec sinkSpec = this.instanceConfig.getFunctionDetails().getSink();
        Object object;
        // If sink classname is not set, we default pulsar sink
        if (sinkSpec.getClassName().isEmpty()) {
            if (StringUtils.isEmpty(sinkSpec.getTopic())) {
                object = PulsarSinkDisable.INSTANCE;
            } else {
                PulsarSinkConfig pulsarSinkConfig = new PulsarSinkConfig();
                pulsarSinkConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.valueOf(
                        this.instanceConfig.getFunctionDetails().getProcessingGuarantees().name()));
                pulsarSinkConfig.setTopic(sinkSpec.getTopic());
                pulsarSinkConfig.setForwardSourceMessageProperty(
                        this.instanceConfig.getFunctionDetails().getSink().isForwardSourceMessageProperty());

                if (!StringUtils.isEmpty(sinkSpec.getSchemaType())) {
                    pulsarSinkConfig.setSchemaType(sinkSpec.getSchemaType());
                } else if (!StringUtils.isEmpty(sinkSpec.getSerDeClassName())) {
                    pulsarSinkConfig.setSerdeClassName(sinkSpec.getSerDeClassName());
                }

                pulsarSinkConfig.setTypeClassName(sinkSpec.getTypeClassName());
                Map<String, String> schemaProperties = new HashMap<>();
                sinkSpec.forEachSchemaProperties(schemaProperties::put);
                pulsarSinkConfig.setSchemaProperties(schemaProperties);

                ProducerSpec conf =
                        this.instanceConfig.getFunctionDetails().getSink().getProducerSpec();
                ProducerConfig.ProducerConfigBuilder builder = ProducerConfig.builder()
                        .maxPendingMessages(conf.getMaxPendingMessages())
                        .maxPendingMessagesAcrossPartitions(conf.getMaxPendingMessagesAcrossPartitions())
                        .batchBuilder(conf.getBatchBuilder())
                        .useThreadLocalProducers(conf.isUseThreadLocalProducers())
                        .cryptoConfig(conf.hasCryptoSpec()
                                ? CryptoUtils.convertFromSpec(conf.getCryptoSpec()) : null)
                        .batchingConfig(BatchingUtils.convertFromSpec(
                                conf.hasBatchingSpec() ? conf.getBatchingSpec() : null))
                        .compressionType(FunctionCommon.convertFromFunctionDetailsCompressionType(
                                conf.getCompressionType()));
                pulsarSinkConfig.setProducerConfig(builder.build());

                V5ProducerFactory v5ProducerFactory = usesClientV5()
                        ? new V5ProducerFactory(clientV5, pulsarSinkConfig.getProducerConfig(),
                                CompressionType.LZ4)
                        : null;
                object = new PulsarSink(this.client, v5ProducerFactory, pulsarSinkConfig, this.properties,
                        this.stats, this.functionClassLoader, this.producerCache);
            }
        } else {
            object = Reflections.createInstance(
                    sinkSpec.getClassName(),
                    this.componentClassLoader);
        }

        if (object instanceof Sink) {
            this.sink = (Sink) object;
            this.sinkTypeArg = TypeResolver.resolveRawArguments(Sink.class, object.getClass())[0];
        } else {
            throw new RuntimeException("Sink does not implement correct interface");
        }

        if (componentType == FunctionDetails.ComponentType.SINK) {
            Thread.currentThread().setContextClassLoader(this.componentClassLoader);
        }
        try {
            log.debug()
                    .attr("sinkConfig", sinkSpec.getConfigs())
                    .attr("contextImpl", contextImpl.toString())
                    .log("Opening Sink");
            this.sink.open(augmentAndFilterConnectorConfig(sinkSpec.getConfigs()), contextImpl);
        } catch (Exception e) {
            log.error().exception(e).log("Sink open produced uncaught exception");
            throw e;
        } finally {
            Thread.currentThread().setContextClassLoader(this.instanceClassLoader);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> Schema<T> getSinkSchema(Record<?> record, Class<T> clazz) {
        SchemaType type = getSchemaTypeOrDefault(record, clazz);
        switch (type) {
            case NONE:
                if (ByteBuffer.class.isAssignableFrom(clazz)) {
                    return (Schema<T>) Schema.BYTEBUFFER;
                } else {
                    return (Schema<T>) Schema.BYTES;
                }

            case AUTO_CONSUME:
            case AUTO:
                return (Schema<T>) Schema.AUTO_CONSUME();

            case STRING:
                return (Schema<T>) Schema.STRING;

            case AVRO:
                return AvroSchema.of(SchemaDefinition.<T>builder()
                    .withPojo(clazz).build());

            case JSON:
                return JSONSchema.of(SchemaDefinition.<T>builder().withPojo(clazz).build());

            case KEY_VALUE:
                return (Schema<T>) Schema.KV_BYTES();

            case PROTOBUF:
                return ProtobufSchema.ofGenericClass(clazz, new HashMap<>());

            case PROTOBUF_NATIVE:
                return ProtobufNativeSchema.ofGenericClass(clazz, new HashMap<>());

            case AUTO_PUBLISH:
                return (Schema<T>) Schema.AUTO_PRODUCE_BYTES();

            default:
                throw new RuntimeException("Unsupported schema type" + type);
        }
    }

    private static SchemaType getSchemaTypeOrDefault(Record<?> record, Class<?> clazz) {
        if (GenericObject.class.isAssignableFrom(clazz)) {
            return SchemaType.AUTO_CONSUME;
        } else if (byte[].class.equals(clazz)
            || ByteBuf.class.equals(clazz)
            || ByteBuffer.class.equals(clazz)) {
            // if sink uses bytes, we should ignore
            return SchemaType.NONE;
        } else {
            Schema<?> schema = record.getSchema();
            if (schema != null) {
                if (schema.getSchemaInfo().getType() == SchemaType.NONE) {
                    return getDefaultSchemaType(clazz);
                } else {
                    return schema.getSchemaInfo().getType();
                }
            } else {
                return getDefaultSchemaType(clazz);
            }
        }
    }

    private static SchemaType getDefaultSchemaType(Class<?> clazz) {
        if (byte[].class.equals(clazz)
            || ByteBuf.class.equals(clazz)
            || ByteBuffer.class.equals(clazz)) {
            return SchemaType.NONE;
        } else if (GenericObject.class.isAssignableFrom(clazz)) {
            // the sink is taking generic record/object, so we do auto schema detection
            return SchemaType.AUTO_CONSUME;
        } else if (String.class.equals(clazz)) {
            // If type is String, then we use schema type string, otherwise we fallback on default schema
            return SchemaType.STRING;
        } else if (isProtobufClass(clazz)) {
            return SchemaType.PROTOBUF;
        } else if (KeyValue.class.equals(clazz)) {
            return SchemaType.KEY_VALUE;
        } else {
            return SchemaType.JSON;
        }
    }

    private static boolean isProtobufClass(Class<?> pojoClazz) {
        try {
            Class<?> protobufBaseClass = Class.forName("com.google.protobuf.Message");
            return protobufBaseClass.isAssignableFrom(pojoClazz);
        } catch (ClassNotFoundException | NoClassDefFoundError e) {
            // If sink does not have protobuf in classpath then it cannot be protobuf
            return false;
        }
    }

}
