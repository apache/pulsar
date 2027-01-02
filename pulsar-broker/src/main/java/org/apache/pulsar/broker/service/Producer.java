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

import static com.scurrilous.circe.checksum.Crc32cIntChecksum.computeChecksum;
import static org.apache.pulsar.broker.service.AbstractReplicator.REPL_PRODUCER_NAME_DELIMITER;
import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_IS_REPL_MARKER;
import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_REPL_SOURCE_POSITION;
import static org.apache.pulsar.common.protocol.Commands.hasChecksum;
import static org.apache.pulsar.common.protocol.Commands.readChecksum;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.CaseFormat;
import com.google.common.base.MoreObjects;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.opentelemetry.api.common.Attributes;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.bookkeeper.mledger.PublishTrace.Stage;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicClosedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicTerminatedException;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.service.persistent.MessageDeduplication.MessageDupUnknownException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.stats.NonPersistentPublisherStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PublisherStatsImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes;

/**
 * Represents a currently connected producer.
 */
public class Producer {

    private static final Logger LOG = Logger.get(Producer.class);
    private final Logger log;

    private final Topic topic;
    // Read and updated on this connection's event loop.
    private PublishTraceRule publishTraceRule;

    private final TransportCnx cnx;
    private final String producerName;
    private final long epoch;
    private final boolean userProvidedProducerName;
    private final long producerId;
    private final String appId;
    private final BrokerInterceptor brokerInterceptor;

    private volatile long pendingPublishAcks = 0;
    private static final AtomicLongFieldUpdater<Producer> pendingPublishAcksUpdater = AtomicLongFieldUpdater
            .newUpdater(Producer.class, "pendingPublishAcks");

    private volatile boolean isClosed = false;
    private volatile boolean fenced = false;
    // Set when the close command of a fenced producer waits for a publish. Only used on the connection's thread.
    private boolean closeCommandPending;
    private boolean removeFromTopicOnClose;
    private boolean cleanupStarted;
    private final CompletableFuture<Void> closeFuture;

    private final PublisherStatsImpl stats;
    private volatile Attributes attributes = null;
    private static final AtomicReferenceFieldUpdater<Producer, Attributes> ATTRIBUTES_FIELD_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(Producer.class, Attributes.class, "attributes");

    private final boolean isRemote;
    private final boolean isRemoteOrShadow;
    private final String remoteCluster;
    private final boolean isNonPersistentTopic;
    private final boolean isShadowTopic;
    private final boolean isEncrypted;
    private final boolean isAutoProduceBytes;
    private final boolean requiresSchemaVersion;

    private final ProducerAccessMode accessMode;
    private Optional<Long> topicEpoch;

    private final Map<String, String> metadata;

    private final SchemaVersion schemaVersion;
    private final String clientAddress; // IP address only, no port number included
    private final AtomicBoolean isDisconnecting = new AtomicBoolean(false);

    /** Broker interceptor create/close lifecycle state, see {@link BrokerInterceptorLifecycle}. */
    private volatile int brokerInterceptorState = BrokerInterceptorLifecycle.NEW;
    private static final AtomicIntegerFieldUpdater<Producer> BROKER_INTERCEPTOR_STATE_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(Producer.class, "brokerInterceptorState");
    /**
     * Bit i is set when interceptor i (see {@code BrokerInterceptors}) returned normally from {@code producerCreated}.
     * Bits for interceptors 64 and up go in {@link #brokerInterceptorCreatedOverflow}, which stays null unless more
     * than 64 interceptors are configured. Both are written on the connection event loop before the transition to
     * CREATED, which publishes them.
     */
    private long brokerInterceptorCreatedMask;
    private long[] brokerInterceptorCreatedOverflow;

    public Producer(Topic topic, TransportCnx cnx, long producerId, String producerName, String appId,
            boolean isEncrypted, Map<String, String> metadata, SchemaVersion schemaVersion, long epoch,
            boolean userProvidedProducerName,
            ProducerAccessMode accessMode,
            Optional<Long> topicEpoch,
            boolean supportsPartialProducer) {
        this(topic, cnx, producerId, producerName, appId, isEncrypted, metadata, schemaVersion, epoch,
                userProvidedProducerName, accessMode, topicEpoch, supportsPartialProducer, false);
    }

    public Producer(Topic topic, TransportCnx cnx, long producerId, String producerName, String appId,
            boolean isEncrypted, Map<String, String> metadata, SchemaVersion schemaVersion, long epoch,
            boolean userProvidedProducerName,
            ProducerAccessMode accessMode,
            Optional<Long> topicEpoch,
            boolean supportsPartialProducer,
            boolean isAutoProduceBytes) {
        this(topic, cnx, producerId, producerName, appId, isEncrypted, metadata, schemaVersion, epoch,
                userProvidedProducerName, accessMode, topicEpoch, supportsPartialProducer, isAutoProduceBytes, false);
    }

    public Producer(Topic topic, TransportCnx cnx, long producerId, String producerName, String appId,
            boolean isEncrypted, Map<String, String> metadata, SchemaVersion schemaVersion, long epoch,
            boolean userProvidedProducerName,
            ProducerAccessMode accessMode,
            Optional<Long> topicEpoch,
            boolean supportsPartialProducer,
            boolean isAutoProduceBytes,
            boolean requiresSchemaVersion) {
        final ServiceConfiguration serviceConf =  cnx.getBrokerService().pulsar().getConfiguration();

        this.topic = topic;
        this.cnx = cnx;
        this.producerId = producerId;
        this.producerName = Objects.requireNonNull(producerName);
        this.userProvidedProducerName = userProvidedProducerName;
        this.epoch = epoch;
        this.closeFuture = new CompletableFuture<>();
        this.appId = appId;
        this.log = LOG.with()
                .attr("topic", topic.getName())
                .attr("producerName", producerName)
                .attr("producerId", producerId)
                .attr("cnx", cnx)
                .build();
        this.isNonPersistentTopic = topic instanceof NonPersistentTopic;
        this.isShadowTopic =
                topic instanceof PersistentTopic && ((PersistentTopic) topic).getShadowSourceTopic().isPresent();

        this.metadata = metadata != null ? metadata : Collections.emptyMap();

        this.stats = isNonPersistentTopic ? new NonPersistentPublisherStatsImpl() : new PublisherStatsImpl();
        stats.setAddress(cnx.clientSourceAddressAndPort());
        stats.setConnectedSince(DateFormatter.now());
        stats.setClientVersion(cnx.getClientVersion());
        stats.setProducerName(producerName);
        stats.producerId = producerId;
        if (serviceConf.isAggregatePublisherStatsByProducerName() && stats.getProducerName() != null) {
            // If true and the client supports partial producer,
            // aggregate publisher stats of PartitionedTopicStats by producerName.
            // Otherwise, aggregate it by list index.
            stats.setSupportsPartialProducer(supportsPartialProducer);
        } else {
            // aggregate publisher stats of PartitionedTopicStats by list index.
            stats.setSupportsPartialProducer(false);
        }
        stats.metadata = this.metadata;
        stats.accessMode = Commands.convertProducerAccessMode(accessMode);


        String replicatorPrefix = serviceConf.getReplicatorPrefix() + ".";
        this.isRemote = producerName.startsWith(replicatorPrefix);
        this.isRemoteOrShadow = isRemoteOrShadow(producerName, serviceConf.getReplicatorPrefix());
        this.remoteCluster = parseRemoteClusterName(producerName, isRemote, replicatorPrefix);

        this.isEncrypted = isEncrypted;
        this.isAutoProduceBytes = isAutoProduceBytes;
        this.requiresSchemaVersion = requiresSchemaVersion;
        this.schemaVersion = schemaVersion;
        this.accessMode = accessMode;
        this.topicEpoch = topicEpoch;

        this.clientAddress = cnx.clientSourceAddress();
        this.brokerInterceptor = cnx.getBrokerService().getInterceptor();
    }

    /**
     * Difference with "isRemote" is whether the prefix string is end with a dot.
     */
    public static boolean isRemoteOrShadow(String producerName, String replicatorPrefix) {
        return producerName != null && producerName.startsWith(replicatorPrefix);
    }

    /**
     * Producer name for replicator is in format.
     * "replicatorPrefix.localCluster" (old)
     * "replicatorPrefix.localCluster-->remoteCluster" (new)
     */
    private String parseRemoteClusterName(String producerName, boolean isRemote, String replicatorPrefix) {
        if (isRemote) {
            String clusterName = producerName.substring(replicatorPrefix.length());
            return clusterName.contains(REPL_PRODUCER_NAME_DELIMITER)
                    ? clusterName.split(REPL_PRODUCER_NAME_DELIMITER)[0] : clusterName;
        }
        return null;
    }

    /**
     * Method to determine if this producer can replace another producer.
     * @param other - producer to compare to this one
     * @return true if this producer is a subsequent instantiation of the same logical producer. Otherwise, false.
     */
    public boolean isSuccessorTo(Producer other) {
        return Objects.equals(producerName, other.producerName)
                && Objects.equals(topic, other.topic)
                && producerId == other.producerId
                && Objects.equals(cnx, other.cnx)
                && other.getEpoch() < epoch;
    }

    public void publishMessage(long producerId, long sequenceId, ByteBuf headersAndPayload, int batchSize,
            boolean isChunked, boolean isMarker, Position position) {
        if (checkAndStartPublish(producerId, sequenceId, headersAndPayload, batchSize, position)) {
            publishMessageToTopic(headersAndPayload, sequenceId, batchSize, isChunked, isMarker, position);
        }
    }

    public void publishMessage(long producerId, long lowestSequenceId, long highestSequenceId,
            ByteBuf headersAndPayload, int batchSize, boolean isChunked, boolean isMarker, Position position) {
        if (lowestSequenceId > highestSequenceId) {
            cnx.execute(() -> {
                cnx.getCommandSender().sendSendError(producerId, highestSequenceId, ServerError.MetadataError,
                        "Invalid lowest or highest sequence id");
                cnx.completedSendOperation(isNonPersistentTopic, headersAndPayload.readableBytes());
            });
            return;
        }
        if (checkAndStartPublish(producerId, highestSequenceId, headersAndPayload, batchSize, position)) {
            publishMessageToTopic(headersAndPayload, lowestSequenceId, highestSequenceId, batchSize, isChunked,
                    isMarker, position);
        }
    }

    public boolean checkAndStartPublish(long producerId, long sequenceId, ByteBuf headersAndPayload, int batchSize,
                                        Position position) {
        if (!isShadowTopic && position != null) {
            cnx.execute(() -> {
                cnx.getCommandSender().sendSendError(producerId, sequenceId, ServerError.NotAllowedError,
                        "Only shadow topic supports sending messages with messageId");
                cnx.completedSendOperation(isNonPersistentTopic, headersAndPayload.readableBytes());
            });
            return false;
        }
        if (isShadowTopic && position == null) {
            cnx.execute(() -> {
                cnx.getCommandSender().sendSendError(producerId, sequenceId, ServerError.NotAllowedError,
                        "Cannot send messages to a shadow topic");
                cnx.completedSendOperation(isNonPersistentTopic, headersAndPayload.readableBytes());
            });
            return false;
        }
        if (isClosed) {
            if (fenced) {
                // An error would make the client reconnect the producer while it is still on this connection.
                // The client fails the message when its reconnect after the close command is rejected.
                int msgSize = headersAndPayload.readableBytes();
                cnx.execute(() -> cnx.completedSendOperation(isNonPersistentTopic, msgSize));
                return false;
            }
            cnx.execute(() -> {
                cnx.getCommandSender().sendSendError(producerId, sequenceId, ServerError.PersistenceError,
                        "Producer is closed");
                cnx.completedSendOperation(isNonPersistentTopic, headersAndPayload.readableBytes());
            });
            return false;
        }

        if (!verifyChecksum(headersAndPayload)) {
            cnx.execute(() -> {
                cnx.getCommandSender().sendSendError(producerId, sequenceId, ServerError.ChecksumError,
                        "Checksum failed on the broker");
                cnx.completedSendOperation(isNonPersistentTopic, headersAndPayload.readableBytes());
            });
            if (topic.isDeduplicationEnabled()) {
                // The client resends all unanswered messages after a checksum error. Fence the producer so the
                // messages behind the corrupted one are not published and cannot advance the deduplication
                // sequence past it, which would make the resend of the corrupted message look like a duplicate.
                fence();
            }
            return false;
        }

        // Transaction commit and abort markers are written directly to the managed ledger by the broker.
        if (Markers.isTxnMarker(Commands.peekMessageMetadata(headersAndPayload, "Check-Txn-Marker", -1))) {
            // The buffer can be released before the task runs.
            int msgSize = headersAndPayload.readableBytes();
            cnx.execute(() -> {
                cnx.getCommandSender().sendSendError(producerId, sequenceId, ServerError.NotAllowedError,
                        "Transaction markers cannot be published by producers");
                cnx.completedSendOperation(isNonPersistentTopic, msgSize);
            });
            return false;
        }

        // Replicators (geo and shadow) copy what the source topic already accepted, including messages without a
        // schema version. Rejecting such a message would stop the topic's replication: they resend it forever.
        if (isAutoProduceBytes && requiresSchemaVersion && !isRemoteOrShadow
                && (cnx.getBrokerService().pulsar().getConfig().isSchemaValidationEnforced()
                || topic.getSchemaValidationEnforced())) {
            headersAndPayload.markReaderIndex();
            MessageMetadata msgMetadata = Commands.parseMessageMetadata(headersAndPayload);
            headersAndPayload.resetReaderIndex();
            if (!msgMetadata.hasSchemaVersion() || msgMetadata.getSchemaVersion().length == 0) {
                // NotAllowedError fails just this send, while clients resend a message rejected with
                // MetadataError until the send timeout expires.
                cnx.execute(() -> {
                    cnx.getCommandSender().sendSendError(producerId, sequenceId, ServerError.NotAllowedError,
                            "Messages from AUTO_PRODUCE_BYTES producers must include a schema version "
                                    + "when schema validation is enforced");
                    cnx.completedSendOperation(isNonPersistentTopic, headersAndPayload.readableBytes());
                });
                return false;
            }
        }

        if (topic.isEncryptionRequired()) {

            headersAndPayload.markReaderIndex();
            MessageMetadata msgMetadata = Commands.parseMessageMetadata(headersAndPayload);
            headersAndPayload.resetReaderIndex();
            int encryptionKeysCount = msgMetadata.getEncryptionKeysCount();
            // Check whether the message is encrypted or not
            if (encryptionKeysCount < 1) {
                log.warn("Messages must be encrypted");
                cnx.execute(() -> {
                    cnx.getCommandSender().sendSendError(producerId, sequenceId, ServerError.MetadataError,
                            "Messages must be encrypted");
                    cnx.completedSendOperation(isNonPersistentTopic, headersAndPayload.readableBytes());
                });
                return false;
            }
        }

        startPublishOperation((int) batchSize, headersAndPayload.readableBytes());
        return true;
    }

    private boolean isSupportsReplDedupByLidAndEid() {
        // Non-Persistent topic does not have ledger id or entry id, so it does not support.
        return cnx.isClientSupportsReplDedupByLidAndEid() && topic.isPersistent();
    }

    private void publishMessageToTopic(ByteBuf headersAndPayload, long sequenceId, int batchSize, boolean isChunked,
                                       boolean isMarker, Position position) {
        MessagePublishContext messagePublishContext =
                MessagePublishContext.get(this, sequenceId, headersAndPayload.readableBytes(),
                        batchSize, isChunked, System.nanoTime(), isMarker, position, isSupportsReplDedupByLidAndEid());
        interceptPublish(headersAndPayload, messagePublishContext);
        topic.publishMessage(headersAndPayload, messagePublishContext);
    }

    private void publishMessageToTopic(ByteBuf headersAndPayload, long lowestSequenceId, long highestSequenceId,
                                       int batchSize, boolean isChunked, boolean isMarker, Position position) {
        MessagePublishContext messagePublishContext = MessagePublishContext.get(this, lowestSequenceId,
                highestSequenceId, headersAndPayload.readableBytes(), batchSize,
                isChunked, System.nanoTime(), isMarker, position, isSupportsReplDedupByLidAndEid());
        interceptPublish(headersAndPayload, messagePublishContext);
        topic.publishMessage(headersAndPayload, messagePublishContext);
    }

    private void interceptPublish(ByteBuf data, MessagePublishContext context) {
        if (brokerInterceptor != null) {
            long start = PublishTrace.now(context.trace);
            try {
                brokerInterceptor.onMessagePublish(this, data, context);
            } catch (Throwable error) {
                context.trace = null;
                throw error;
            }
            PublishTrace.finish(context.trace, Stage.PUBLISH_INTERCEPTOR_ON_PUBLISH, start);
        }
    }

    public void refreshPublishTraceRule() {
        publishTraceRule = topic instanceof PersistentTopic pt ? pt.activePublishTraceRule() : null;
    }

    private PublishTrace samplePublish() {
        if (publishTraceRule == null) {
            return null;
        }
        if (System.currentTimeMillis() >= publishTraceRule.expiresAt()) {
            refreshPublishTraceRule();
        }
        return publishTraceRule != null && publishTraceRule.samples()
                ? new PublishTrace(publishTraceRule.thresholdMs()) : null;
    }

    private boolean verifyChecksum(ByteBuf headersAndPayload) {
        if (hasChecksum(headersAndPayload)) {
            int readerIndex = headersAndPayload.readerIndex();

            try {
                int checksum = readChecksum(headersAndPayload);
                long computedChecksum = computeChecksum(headersAndPayload);
                if (checksum == computedChecksum) {
                    return true;
                } else {
                    log.error("Failed to verify checksum");
                    return false;
                }
            } finally {
                headersAndPayload.readerIndex(readerIndex);
            }
        } else {
            // ignore if checksum is not available
            log.debug("Payload does not have checksum to verify");
            return true;
        }
    }

    private void startPublishOperation(int batchSize, long msgSize) {
        // A single thread is incrementing/decrementing this counter, so we can use lazySet which doesn't involve a mem
        // barrier
        pendingPublishAcksUpdater.lazySet(this, pendingPublishAcks + 1);
        // increment publish-count
        this.getTopic().incrementPublishCount(this, batchSize, msgSize);
    }

    private void publishOperationCompleted() {
        long newPendingPublishAcks = this.pendingPublishAcks - 1;
        pendingPublishAcksUpdater.lazySet(this, newPendingPublishAcks);

        if (newPendingPublishAcks == 0 && closeCommandPending) {
            closeCommandPending = false;
            cnx.closeProducer(this);
        }

        // Check the close future to avoid grabbing the mutex every time the pending acks goes down to 0
        if (newPendingPublishAcks == 0 && !closeFuture.isDone()) {
            boolean shouldCloseNow;
            synchronized (this) {
                shouldCloseNow = isClosed && !closeFuture.isDone();
            }
            if (shouldCloseNow) {
                closeNow(true);
            }
        }
    }

    public void recordMessageDrop(int batchSize) {
        if (stats instanceof NonPersistentPublisherStatsImpl nonPersistentPublisherStats) {
            nonPersistentPublisherStats.recordMsgDrop(batchSize);
        }
    }

    /**
     * Return the sequence id of.
     *
     * @return the sequence id
     */
    public long getLastSequenceId() {
        if (isNonPersistentTopic) {
            return -1;
        } else {
            return ((PersistentTopic) topic).getLastPublishedSequenceId(producerName);
        }
    }

    public TransportCnx getCnx() {
        return this.cnx;
    }

    /**
     * MessagePublishContext implements Position because that ShadowManagedLedger need to know the source position info.
     */
    private static final class MessagePublishContext implements PublishContext, Runnable, Position {
        /*
         * To store context information built by message payload
         * processors (time duration, size etc), if any configured
         */
        Map<String, Object> propertyMap;
        private Producer producer;
        private long sequenceId;
        private long ledgerId;
        private long entryId;
        private int msgSize;
        private int batchSize;
        private boolean chunked;
        private boolean isMarker;
        private boolean supportsReplDedupByLidAndEid;

        private long startTimeNs;
        private PublishTrace trace;
        private long receiptEnqueued;

        @Override
        public PublishTrace getPublishTrace() {
            return trace;
        }

        private String originalProducerName;
        private long originalSequenceId;

        private long highestSequenceId;
        private long originalHighestSequenceId;

        private long entryTimestamp;

        @Override
        public long getLedgerId() {
            return ledgerId;
        }

        @Override
        public long getEntryId() {
            return entryId;
        }

        public String getProducerName() {
            return producer.getProducerName();
        }

        public long getSequenceId() {
            return sequenceId;
        }

        @Override
        public boolean isChunked() {
            return chunked;
        }

        @Override
        public long getEntryTimestamp() {
            return entryTimestamp;
        }

        @Override
        public void setEntryTimestamp(long entryTimestamp) {
            this.entryTimestamp = entryTimestamp;
        }
        @Override
        public void setProperty(String propertyName, Object value){
            if (this.propertyMap == null) {
                this.propertyMap = new HashMap<>();
            }
            this.propertyMap.put(propertyName, value);
        }

        @Override
        public Object getProperty(String propertyName){
            if (this.propertyMap != null) {
                return this.propertyMap.get(propertyName);
            } else {
                return null;
            }
        }

        @Override
        public long getHighestSequenceId() {
            return highestSequenceId;
        }

        @Override
        public void setOriginalProducerName(String originalProducerName) {
            this.originalProducerName = originalProducerName;
        }

        @Override
        public void setOriginalSequenceId(long originalSequenceId) {
            this.originalSequenceId = originalSequenceId;
        }

        @Override
        public String getOriginalProducerName() {
            return originalProducerName;
        }

        @Override
        public long getOriginalSequenceId() {
            return originalSequenceId;
        }

        @Override
        public boolean supportsReplDedupByLidAndEid() {
            return supportsReplDedupByLidAndEid;
        }

        @Override
        public void setOriginalHighestSequenceId(long originalHighestSequenceId) {
            this.originalHighestSequenceId = originalHighestSequenceId;
        }

        @Override
        public long getOriginalHighestSequenceId() {
            return originalHighestSequenceId;
        }

        /**
         * Executed from managed ledger thread when the message is persisted.
         */
        @Override
        public void completed(Exception exception, long ledgerId, long entryId) {
            if (exception != null) {
                trace = null;
                final ServerError serverError = getServerError(exception);

                producer.cnx.execute(() -> {
                    // if the topic is transferring, we don't send error code to the clients.
                    if (producer.getTopic().isTransferring()) {
                        producer.log.debug()
                                .exception(exception)
                                .log("Received producer exception while transferring");
                    } else if (!(exception instanceof TopicClosedException)) {
                        // For TopicClosed exception there's no need to send explicit error, since the client was
                        // already notified
                        // For TopicClosingOrDeleting exception, a notification will be sent separately
                        long callBackSequenceId = Math.max(highestSequenceId, sequenceId);
                        PulsarCommandSender sender = producer.cnx.getCommandSender();
                        if (producer.isRemoteOrShadow && serverError == ServerError.PersistenceError) {
                            Object position = getProperty(MSG_PROP_REPL_SOURCE_POSITION);
                            sender.sendReplicationSendError(producer.producerId, callBackSequenceId, serverError,
                                    exception.getMessage(), position instanceof long[] pair && pair.length == 2
                                            ? pair : null, exception instanceof MessageDupUnknownException);
                        } else {
                            sender.sendSendError(producer.producerId, callBackSequenceId, serverError,
                                    exception.getMessage());
                        }
                    }
                    producer.cnx.completedSendOperation(producer.isNonPersistentTopic, msgSize);
                    producer.publishOperationCompleted();
                    recycle();
                });
            } else {
                producer.log.debug()
                        .attr("sequenceId", sequenceId)
                        .log("Triggered send callback");

                this.ledgerId = ledgerId;
                this.entryId = entryId;
                receiptEnqueued = PublishTrace.now(trace);
                try {
                    producer.cnx.execute(this);
                } catch (RuntimeException rejected) {
                    trace = null;
                    throw rejected;
                }
            }
        }

        private ServerError getServerError(Exception exception) {
            ServerError serverError;
            if (exception instanceof TopicTerminatedException) {
                serverError = ServerError.TopicTerminatedError;
            } else if (exception instanceof BrokerServiceException.NotAllowedException) {
                serverError = ServerError.NotAllowedError;
            } else {
                serverError = ServerError.PersistenceError;
            }
            return serverError;
        }

        /**
         * Executed from I/O thread when sending receipt back to client.
         */
        @Override
        public void run() {
            PublishTrace.finish(trace, Stage.RECEIPT_QUEUE, receiptEnqueued);
            producer.log.debug()
                    .attr("sequenceId", sequenceId)
                    .log("Persisted message");

            // stats
            producer.stats.recordMsgIn(batchSize, msgSize);
            producer.topic.recordAddLatency(System.nanoTime() - startTimeNs, TimeUnit.NANOSECONDS);
            if (producer.isRemoteOrShadow && producer.isSupportsReplDedupByLidAndEid()) {
                sendSendReceiptResponseRepl();
            } else {
                // Repl V1 is the same as normal for this handling.
                sendSendReceiptResponseNormal();
            }
            producer.cnx.completedSendOperation(producer.isNonPersistentTopic, msgSize);
            if (this.chunked) {
                producer.stats.recordChunkedMsgIn();
            }
            try {
                if (producer.brokerInterceptor != null) {
                    producer.brokerInterceptor.messageProduced(
                            (ServerCnx) producer.cnx, producer, startTimeNs, ledgerId, entryId, this);
                }
            } finally {
                // After the last ack, closeNow schedules producerClosed on the connection executor; run it only after
                // messageProduced for this publish. Always decrement pending acks even when the plugin throws.
                producer.publishOperationCompleted();
                recycle();
            }
        }

        private void sendSendReceiptResponseRepl() {
            // Case-1: is a repl marker.
            boolean isReplMarker = getProperty(MSG_PROP_IS_REPL_MARKER) != null;
            if (isReplMarker) {
                sendReceipt(sequenceId, Long.MIN_VALUE);

                return;
            }
            // Case-2: is a repl message.
            Object positionPairObj = getProperty(MSG_PROP_REPL_SOURCE_POSITION);
            if (positionPairObj == null || !(positionPairObj instanceof long[])
                    || ((long[]) positionPairObj).length < 2) {
                trace = null;
                producer.log.error()
                        .attr("supportsReplDedupByLidAndEid", supportsReplDedupByLidAndEid())
                        .attr("sequenceId", getSequenceId())
                        .attr("propKey", MSG_PROP_REPL_SOURCE_POSITION)
                        .log("Message cannot determine whether the message is duplicated due to the acquired "
                                + "message props being invalid, prop not in expected format");
                producer.cnx.getCommandSender().sendSendError(producer.producerId,
                        Math.max(highestSequenceId, sequenceId),
                        ServerError.PersistenceError, "Message can not determine whether the message is"
                                + " duplicated due to the acquired messages props were are invalid");
                return;
            }
            long[] positionPair = (long[]) positionPairObj;
            long replSequenceLId = positionPair[0];
            long replSequenceEId = positionPair[1];
            sendReceipt(replSequenceLId, replSequenceEId);
        }

        private void sendSendReceiptResponseNormal() {
            sendReceipt(sequenceId, highestSequenceId);
        }

        private void sendReceipt(long sequence, long highest) {
            var sender = producer.cnx.getCommandSender();
            long start = PublishTrace.now(trace);
            PublishTrace recording = trace;
            trace = null;
            sender.sendSendReceiptResponse(producer.producerId, sequence, highest, ledgerId, entryId);
            if (recording != null) {
                String message = recording.receipt(producer.topic.getName(), start, System.nanoTime());
                if (message != null) {
                    LOG.info().log(message);
                }
            }
        }

        static MessagePublishContext get(Producer producer, long sequenceId, int msgSize, int batchSize,
                                         boolean chunked, long startTimeNs, boolean isMarker, Position position,
                                         boolean supportsReplDedupByLidAndEid) {
            MessagePublishContext callback = RECYCLER.get();
            callback.producer = producer;
            callback.sequenceId = sequenceId;
            callback.msgSize = msgSize;
            callback.batchSize = batchSize;
            callback.chunked = chunked;
            callback.originalProducerName = null;
            callback.originalSequenceId = -1L;
            callback.startTimeNs = startTimeNs;
            callback.isMarker = isMarker;
            callback.supportsReplDedupByLidAndEid = supportsReplDedupByLidAndEid;
            callback.ledgerId = position == null ? -1 : position.getLedgerId();
            callback.entryId = position == null ? -1 : position.getEntryId();
            if (callback.propertyMap != null) {
                callback.propertyMap.clear();
            }
            callback.trace = producer.samplePublish();
            return callback;
        }

        static MessagePublishContext get(Producer producer, long lowestSequenceId, long highestSequenceId, int msgSize,
                             int batchSize, boolean chunked, long startTimeNs, boolean isMarker, Position position,
                             boolean supportsReplDedupByLidAndEid) {
            MessagePublishContext callback = RECYCLER.get();
            callback.producer = producer;
            callback.sequenceId = lowestSequenceId;
            callback.highestSequenceId = highestSequenceId;
            callback.msgSize = msgSize;
            callback.batchSize = batchSize;
            callback.originalProducerName = null;
            callback.originalSequenceId = -1L;
            callback.startTimeNs = startTimeNs;
            callback.chunked = chunked;
            callback.isMarker = isMarker;
            callback.supportsReplDedupByLidAndEid = supportsReplDedupByLidAndEid;
            callback.ledgerId = position == null ? -1 : position.getLedgerId();
            callback.entryId = position == null ? -1 : position.getEntryId();
            if (callback.propertyMap != null) {
                callback.propertyMap.clear();
            }
            callback.trace = producer.samplePublish();
            return callback;
        }

        @Override
        public long getNumberOfMessages() {
            return batchSize;
        }

        @Override
        public long getMsgSize() {
            return  msgSize;
        }

        @Override
        public boolean isMarkerMessage() {
            return isMarker;
        }

        private final Handle<MessagePublishContext> recyclerHandle;

        private MessagePublishContext(Handle<MessagePublishContext> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        private static final Recycler<MessagePublishContext> RECYCLER = new Recycler<MessagePublishContext>() {
            protected MessagePublishContext newObject(Handle<MessagePublishContext> handle) {
                return new MessagePublishContext(handle);
            }
        };

        public void recycle() {
            trace = null;
            producer = null;
            sequenceId = -1L;
            highestSequenceId = -1L;
            originalSequenceId = -1L;
            originalHighestSequenceId = -1L;
            msgSize = 0;
            ledgerId = -1L;
            entryId = -1L;
            batchSize = 0;
            startTimeNs = -1L;
            chunked = false;
            isMarker = false;
            if (propertyMap != null) {
                propertyMap.clear();
            }
            recyclerHandle.recycle(this);
        }
    }

    public Topic getTopic() {
        return topic;
    }

    public String getProducerName() {
        return producerName;
    }

    public long getProducerId() {
        return producerId;
    }

    public Map<String, String> getMetadata() {
        return metadata;
    }

    @Override
    public String toString() {
        return MoreObjects.toStringHelper(this).add("topic", topic).add("client", cnx.toString())
                .add("producerName", producerName).add("producerId", producerId).toString();
    }

    /**
     * Close the producer immediately if: a. the connection is dropped b. it's a graceful close and no pending publish
     * acks are left else wait for pending publish acks
     *
     * @return completable future indicate completion of close
     */
    public CompletableFuture<Void> close(boolean removeFromTopic) {
        boolean shouldCloseNow = false;
        synchronized (this) {
            log.debug().attr("isClosed", isClosed).log("Closing producer");

            if (!isClosed) {
                isClosed = true;
                removeFromTopicOnClose = removeFromTopic;
                log.debug()
                        .attr("isActive", cnx.isActive())
                        .attr("pendingPublishAcks", pendingPublishAcks)
                        .log("Trying to close producer");
                shouldCloseNow = !cnx.isActive() || pendingPublishAcks == 0;
            }
        }
        // closeNow acquires the topic lock, so it must not be called with the monitor held
        if (shouldCloseNow) {
            closeNow(removeFromTopic);
        }
        return closeFuture;
    }

    public void closeNow(boolean removeFromTopic) {
        boolean removeProducer;
        synchronized (this) {
            if (cleanupStarted) {
                return;
            }
            cleanupStarted = true;
            // The first close request decides: close(false) keeps the producer on the topic for its replacement
            removeProducer = isClosed ? removeFromTopicOnClose : removeFromTopic;
        }
        if (removeProducer) {
            topic.removeProducer(this);
        }
        if (fenced && cnx.isActive()) {
            sendCloseCommand();
        } else {
            cnx.removedProducer(this);
        }

        log.debug("Removed producer");
        // closeNow is often reached under the topic write lock; run interceptor callbacks on the connection thread.
        cnx.scheduleNotifyProducerClosed(this);
        closeFuture.complete(null);
        isDisconnecting.set(false);
    }

    /**
     * Closes a producer that another producer fenced out. Unlike {@link #close(boolean)}, it also sends the close
     * command to the client, so that the client stops using the producer and the connection ignores the messages
     * that are already in flight. The close command follows the answers to the publishes that are pending now,
     * because the client drops the answers for a producer that it has removed from the connection.
     *
     * @return completable future indicate completion of close
     */
    public CompletableFuture<Void> fence() {
        fenced = true;
        return close(true);
    }

    private void sendCloseCommand() {
        try {
            cnx.execute(() -> {
                // close() can read no pending publish while a message is between the closed check and its count.
                // This thread starts and completes the publishes, so that message is counted here.
                if (pendingPublishAcks == 0) {
                    cnx.closeProducer(this);
                } else {
                    closeCommandPending = true;
                }
            });
        } catch (RejectedExecutionException e) {
            log.debug().exception(e).log("Failed to send the close command to the fenced producer");
            cnx.removedProducer(this);
        }
    }

    /**
     * Internal broker API, not for plugin use: records that interceptor {@code interceptorIndex} returned normally from
     * {@code producerCreated}, so it receives the matching close callback. Called by {@code BrokerInterceptors}.
     */
    public void markBrokerInterceptorCreatedNotified(int interceptorIndex) {
        if (interceptorIndex < Long.SIZE) {
            brokerInterceptorCreatedMask |= 1L << interceptorIndex;
        } else {
            brokerInterceptorCreatedOverflow = BrokerInterceptorLifecycle.setOverflowBit(
                    brokerInterceptorCreatedOverflow, interceptorIndex);
        }
    }

    /** Internal broker API, not for plugin use. See {@link #markBrokerInterceptorCreatedNotified(int)}. */
    public boolean wasBrokerInterceptorCreatedNotified(int interceptorIndex) {
        return BrokerInterceptorLifecycle.isCreatedBitSet(brokerInterceptorCreatedMask,
                brokerInterceptorCreatedOverflow, interceptorIndex);
    }

    /** See {@link BrokerInterceptorLifecycle#startCreate}. */
    boolean startBrokerInterceptorCreate() {
        return BrokerInterceptorLifecycle.startCreate(BROKER_INTERCEPTOR_STATE_UPDATER, this);
    }

    /** See {@link BrokerInterceptorLifecycle#finishCreate}. */
    boolean finishBrokerInterceptorCreate() {
        return BrokerInterceptorLifecycle.finishCreate(BROKER_INTERCEPTOR_STATE_UPDATER, this);
    }

    /** See {@link BrokerInterceptorLifecycle#claimClose}; true only if some {@code producerCreated} succeeded. */
    boolean claimBrokerInterceptorClose() {
        return BrokerInterceptorLifecycle.claimClose(BROKER_INTERCEPTOR_STATE_UPDATER, this)
                && (brokerInterceptorCreatedMask != 0 || brokerInterceptorCreatedOverflow != null);
    }

    public CompletableFuture<Void> disconnect() {
        return disconnect(Optional.empty());
    }

    /**
     * It closes the producer from server-side and sends command to client to disconnect producer from existing
     * connection without closing that connection.
     *
     * @return Completable future indicating completion of producer close
     */
    public CompletableFuture<Void> disconnect(Optional<BrokerLookupData> assignedBrokerLookupData) {
        if (!closeFuture.isDone() && isDisconnecting.compareAndSet(false, true)) {
            log.info()
                    .attr("assignedBrokerLookupData", assignedBrokerLookupData)
                    .log("Disconnecting producer");
            cnx.execute(() -> {
                cnx.closeProducer(this, assignedBrokerLookupData);
                closeNow(true);
            });
        }
        return closeFuture;
    }

    public void topicMigrated(Optional<ClusterUrl> clusterUrl) {
        if (clusterUrl.isPresent()) {
            ClusterUrl url = clusterUrl.get();
            cnx.getCommandSender().sendTopicMigrated(ResourceType.Producer, producerId, url.getBrokerServiceUrl(),
                    url.getBrokerServiceUrlTls());
            disconnect();
        }
    }

    public void updateRates() {
        stats.calculateRates();
        if (stats.getMsgChunkIn().getCount() > 0 && topic instanceof PersistentTopic persistentTopic) {
            persistentTopic.msgChunkPublished = true;
        }
    }

    public boolean isRemote() {
        return isRemote;
    }

    public String getRemoteCluster() {
        return remoteCluster;
    }

    public PublisherStatsImpl getStats() {
        return stats;
    }

    public boolean isNonPersistentTopic() {
        return isNonPersistentTopic;
    }

    public long getEpoch() {
        return epoch;
    }

    public boolean isUserProvidedProducerName() {
        return userProvidedProducerName;
    }

    @VisibleForTesting
    long getPendingPublishAcks() {
        return pendingPublishAcks;
    }

    @VisibleForTesting
    boolean isClosed() {
        return isClosed;
    }

    public CompletableFuture<Void> checkPermissionsAsync() {
        TopicName topicName = TopicName.get(topic.getName());
        if (cnx.getBrokerService().getAuthorizationService() != null) {
            return cnx.getBrokerService().getAuthorizationService()
                    .allowTopicOperationAsync(topicName, TopicOperation.PRODUCE, appId, cnx.getAuthenticationData())
                    .handle((ok, ex) -> {
                        if (ex != null) {
                            log.warn()
                                    .attr("appId", appId)
                                    .exception(ex)
                                    .log("Got unexpected error while authorizing");
                        }

                        if (ok == null || !ok) {
                            log.info()
                                    .attr("appId", appId)
                                    .log("Not allowed to produce on topic anymore");
                            disconnect();
                        }

                        return null;
                    });
        }
        return CompletableFuture.completedFuture(null);
    }

    public void checkEncryption() {
        if (topic.isEncryptionRequired() && !isEncrypted) {
            log.info("Unencrypted producer is not allowed to produce on topic anymore");
            disconnect();
        }
    }

    public void publishTxnMessage(TxnID txnID, long producerId, long sequenceId, long highSequenceId,
                                  ByteBuf headersAndPayload, int batchSize, boolean isChunked, boolean isMarker) {
        if (!checkAndStartPublish(producerId, sequenceId, headersAndPayload, batchSize, null)) {
            return;
        }
        MessagePublishContext messagePublishContext =
                MessagePublishContext.get(this, sequenceId, highSequenceId,
                        headersAndPayload.readableBytes(), batchSize, isChunked, System.nanoTime(), isMarker, null,
                        cnx.isClientSupportsReplDedupByLidAndEid());
        interceptPublish(headersAndPayload, messagePublishContext);
        topic.publishTxnMessage(txnID, headersAndPayload, messagePublishContext);
    }

    public SchemaVersion getSchemaVersion() {
        return schemaVersion;
    }

    public ProducerAccessMode getAccessMode() {
        return accessMode;
    }

    public Optional<Long> getTopicEpoch() {
        return topicEpoch;
    }

    public String getClientAddress() {
        return clientAddress;
    }

    public boolean isDisconnecting() {
        return isDisconnecting.get();
    }
    public Attributes getOpenTelemetryAttributes() {
        if (attributes != null) {
            return attributes;
        }
        return ATTRIBUTES_FIELD_UPDATER.updateAndGet(this, old -> {
            if (old != null) {
                return old;
            }
            var topicName = TopicName.get(topic.getName());
            var builder = Attributes.builder()
                    .put(OpenTelemetryAttributes.PULSAR_PRODUCER_NAME, producerName)
                    .put(OpenTelemetryAttributes.PULSAR_PRODUCER_ID, producerId)
                    .put(OpenTelemetryAttributes.PULSAR_PRODUCER_ACCESS_MODE,
                            CaseFormat.UPPER_CAMEL.to(CaseFormat.LOWER_UNDERSCORE, accessMode.name()))
                    .put(OpenTelemetryAttributes.PULSAR_DOMAIN, topicName.getDomain().toString())
                    .put(OpenTelemetryAttributes.PULSAR_TENANT, topicName.getTenant())
                    .put(OpenTelemetryAttributes.PULSAR_NAMESPACE, topicName.getNamespace())
                    .put(OpenTelemetryAttributes.PULSAR_TOPIC, topicName.getPartitionedTopicName());
            if (topicName.isPartitioned()) {
                builder.put(OpenTelemetryAttributes.PULSAR_PARTITION_INDEX, topicName.getPartitionIndex());
            }
            return builder.build();
        });
    }
}
