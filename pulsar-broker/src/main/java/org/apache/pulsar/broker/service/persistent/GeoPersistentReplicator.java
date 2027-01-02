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
package org.apache.pulsar.broker.service.persistent;

import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_REPL_SOURCE_POSITION;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.util.FutureUtil;

public class GeoPersistentReplicator extends PersistentReplicator {

    private static final Logger LOG = Logger.get(GeoPersistentReplicator.class);
    protected final Logger log;

    public GeoPersistentReplicator(PersistentTopic topic, ManagedCursor cursor, String localCluster,
                                   String remoteCluster, BrokerService brokerService,
                                   PulsarClientImpl replicationClient, PulsarAdmin replicationAdmin)
            throws PulsarServerException {
        super(localCluster, topic, cursor, remoteCluster, topic.getName(), brokerService, replicationClient,
                replicationAdmin);
        this.log = LOG.with().ctx(super.log).build();
    }

    /**
     * @return Producer name format : replicatorPrefix.localCluster-->remoteCluster
     */
    @Override
    protected String getProducerName() {
        return getReplicatorName(replicatorPrefix, localCluster) + REPL_PRODUCER_NAME_DELIMITER + remoteCluster;
    }

    @Override
    protected CompletableFuture<Void> prepareCreateProducer() {
        return createRemoteTopicIfDoesNotExist(TopicName.get(localTopicName).getPartitionedTopicName());
    }

    private CompletableFuture<Integer> getLocalPartitionMetadata(String topic) {
        return admin.topics().getPartitionedTopicMetadataAsync(topic)
                .thenApply(metadata -> metadata.partitions)
                .exceptionallyCompose(t -> {
                    Throwable actEx = FutureUtil.unwrapCompletionException(t);
                    if (actEx instanceof PulsarAdminException.NotFoundException && !topic.equals(localTopicName)) {
                        // Legacy edge case: Local topic is non-partitioned but name ends with "-partition-{num}".
                        // This should never happen in practice because PIP-414 disables this naming pattern.
                        // Fall back only once: if "localTopicName" is not found either (e.g. the local topic was
                        // deleted concurrently), fail and let "startProducer" retry with backoff.
                        return createRemoteTopicIfDoesNotExist(localTopicName)
                                .thenApply(__ -> -1); // Special marker
                    }
                    return CompletableFuture.failedFuture(actEx);
                });
    }

    private CompletableFuture<Integer> getRemotePartitionMetadata(String topic) {
        return replicationAdmin.topics().getPartitionedTopicMetadataAsync(topic)
                .thenApply(metadata -> metadata.partitions)
                .exceptionallyCompose(t -> {
                    Throwable actEx = FutureUtil.unwrapCompletionException(t);
                    if (actEx instanceof PulsarAdminException.NotFoundException) {
                        return CompletableFuture.completedFuture(-1); // Topic doesn't exist
                    }
                    return CompletableFuture.failedFuture(actEx);
                });
    }

    private CompletableFuture<Void> handlePartitionComparison(String topic, int localPartitions, int remotePartitions) {
        // Skip if already handled by recursion
        if (localPartitions == -1) {
            return CompletableFuture.completedFuture(null);
        }

        // Remote topic doesn't exist - create it
        if (remotePartitions == -1) {
            if (!brokerService.getPulsar().getConfig().isCreateTopicToRemoteClusterForReplication()) {
                TargetMetadataFailure failure = TargetMetadataFailure.missingTopic(localPartitions);
                log.error(failure.action);
                return CompletableFuture.failedFuture(failure);
            }

            CompletableFuture<Void> createFuture = localPartitions == 0
                    ? replicationAdmin.topics().createNonPartitionedTopicAsync(topic)
                    : replicationAdmin.topics().createPartitionedTopicAsync(topic, localPartitions);

            return createFuture.whenComplete((__, t) -> {
                if (t != null) {
                    log.error()
                            .attr("localPartitions", localPartitions)
                            .exception(t)
                            .log("Failed to create topic on remote cluster");
                }
            });
        }

        // Both exist - verify compatibility
        if (localPartitions == remotePartitions) {
            return CompletableFuture.completedFuture(null);
        }

        // Incompatible partitions
        TargetMetadataFailure failure = TargetMetadataFailure.partitionMismatch(localPartitions, remotePartitions);
        log.error(failure.action);
        return CompletableFuture.failedFuture(failure);
    }

    private CompletableFuture<Void> createRemoteTopicIfDoesNotExist(String partitionedTopic) {
        return getLocalPartitionMetadata(partitionedTopic)
                .thenCompose(localPartitions ->
                        getRemotePartitionMetadata(partitionedTopic).thenCompose(remotePartitions ->
                                handlePartitionComparison(partitionedTopic, localPartitions, remotePartitions)
                        )
                );
    }

    @Override
    @SuppressWarnings("unchecked")
    protected boolean replicateEntries(List<Entry> entries, final InFlightTask inFlightTask) {
        boolean atLeastOneMessageSentForReplication = false;
        boolean isEnableReplicatedSubscriptions =
                brokerService.pulsar().getConfiguration().isEnableReplicatedSubscriptions();

        // This flag is set to true when we skip at least one local message,
        // in order to skip remaining local messages.
        boolean skipRemainingMessages = false;
        for (int i = 0; i < entries.size(); i++) {
            Entry entry = entries.get(i);
            MessageImpl msg = null;
            boolean handedToProducer = false;
            try {
                // Skip the messages since the replicator need to fetch the schema info to replicate the schema to the
                // remote cluster. Rewind the cursor first and continue the message read after fetched the schema.
                if (skipRemainingMessages) {
                    continue;
                }
                int length = entry.getLength();
                ByteBuf headersAndPayload = entry.getDataBuffer();
                try {
                    msg = MessageImpl.deserializeSkipBrokerEntryMetaData(headersAndPayload);
                } catch (Throwable t) {
                    log.error()
                            .attr("position", entry.getPosition())
                            .attr("length", length)
                            .exception(t)
                            .log("Failed to deserialize message");
                    cursor.asyncDelete(entry.getPosition(), this, entry.getPosition());
                    continue;
                }

                if (Markers.isTxnMarker(msg.getMessageBuilder())) {
                    cursor.asyncDelete(entry.getPosition(), this, entry.getPosition());
                    continue;
                }
                if (topic.getShadowSourceTopic().isPresent()
                        && msg.getMessageBuilder().hasMarkerType()
                        && Markers.isReplicationMarker(msg.getMessageBuilder().getMarkerType())) {
                    // These markers belong to the source topic and must not be applied on the remote copy of a
                    // shadow topic, which is an ordinary topic with its own ledgers.
                    log.debug()
                            .attr("position", entry.getPosition())
                            .attr("markerType", msg.getMessageBuilder().getMarkerType())
                            .log("Skipping replicated subscription marker on a shadow topic");
                    cursor.asyncDelete(entry.getPosition(), this, entry.getPosition());
                    continue;
                }
                if (msg.getMessageBuilder().hasTxnidLeastBits() && msg.getMessageBuilder().hasTxnidMostBits()) {
                    TxnID tx = new TxnID(msg.getMessageBuilder().getTxnidMostBits(),
                            msg.getMessageBuilder().getTxnidLeastBits());
                    if (topic.isTxnAborted(tx, entry.getPosition())) {
                        cursor.asyncDelete(entry.getPosition(), this, entry.getPosition());
                        continue;
                    }
                }

                if (isEnableReplicatedSubscriptions) {
                    checkReplicatedSubscriptionMarker(entry.getPosition(), msg, headersAndPayload);
                }

                if (msg.isReplicated()) {
                    // Discard messages that were already replicated into this region
                    cursor.asyncDelete(entry.getPosition(), this, entry.getPosition());
                    continue;
                }

                if (msg.hasReplicateTo() && !msg.getReplicateTo().contains(remoteCluster)) {
                    log.debug()
                            .attr("position", entry.getPosition())
                            .attr("replicateTo", msg.getReplicateTo())
                            .log("Skipping message");
                    cursor.asyncDelete(entry.getPosition(), this, entry.getPosition());
                    continue;
                }

                if (msg.isExpired(messageTTLInSeconds)) {
                    msgExpired.recordEvent(0 /* no value stat */);
                    log.debug()
                            .attr("position", entry.getPosition())
                            .attr("replicateTo", msg.getReplicateTo())
                            .log("Discarding expired message");
                    cursor.asyncDelete(entry.getPosition(), this, entry.getPosition());
                    continue;
                }

                ProducerImpl producer = this.producer;
                if (STATE_UPDATER.get(this) != State.Started || producer == null
                        || inFlightTask.isSkipReadResultDueToCursorRewind()) {
                    // The producer is not ready yet after having stopped/restarted. Drop the message because it will
                    // recover when the producer is ready
                    log.debug()
                            .attr("position", entry.getPosition())
                            .log("Dropping read message because producer is not ready");
                    skipRemainingMessages = true;
                    if (!inFlightTask.isSkipReadResultDueToCursorRewind()) {
                        beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding.Disconnecting);
                        doRewindCursor(true);
                    }
                    continue;
                }

                dispatchRateLimiter.ifPresent(rateLimiter -> rateLimiter.consumeDispatchQuota(1, entry.getLength()));
                msg.setReplicatedFrom(localCluster);

                CompletableFuture<SchemaInfo> schemaFuture = getSchemaInfo(msg);
                if (!schemaFuture.isDone() || schemaFuture.isCompletedExceptionally()) {
                    /**
                     * Skip in flight reading tasks.
                     * Explain the result of the race-condition between:
                     *   - {@link #readMoreEntries}
                     *   - {@link #beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding)}
                     * Since the read scheduling path in {@link #readMoreEntries()} and
                     *   {@link #beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding)} update in-flight
                     * read state under the same lock, it is safe.
                     */
                    beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding.Fetching_Schema);
                    // Mark the replicator is fetching the schema for now and rewind the cursor
                    // and trigger the next read after complete the schema fetching.
                    skipRemainingMessages = true;
                    log.info("Pause the data replication due to new detected schema");
                    schemaFuture.whenComplete((__, e) -> {
                        if (e != null) {
                            delayReadRetry();
                            log.warn()
                                    .exception(e)
                                    .log("Failed to get schema from local cluster, will try in the next loop");
                            log.debug("Retrying the data replication after a failed schema fetch");
                        } else {
                            log.info("Resume the data replication after the schema fetching done");
                        }
                        doRewindCursor(e == null);
                    });
                } else {
                    msg.setSchemaInfoForReplicator(schemaFuture.get());
                    msg.getMessageBuilder().clearTxnidMostBits();
                    msg.getMessageBuilder().clearTxnidLeastBits();
                    // Add props for sequence checking.
                    msg.getMessageBuilder().addProperty().setKey(MSG_PROP_REPL_SOURCE_POSITION)
                            .setValue(String.format("%s:%s", entry.getLedgerId(), entry.getEntryId()));
                    msgOut.recordEvent(headersAndPayload.readableBytes());
                    stats.incrementMsgOutCounter();
                    stats.incrementBytesOutCounter(headersAndPayload.readableBytes());
                    // Increment pending messages for messages produced locally
                    log.debug()
                            .attr("ledgerId", entry.getLedgerId())
                            .attr("entryId", entry.getEntryId())
                            .log("Publishing");
                    ProducerSendCallback callback = ProducerSendCallback.create(this, entry, msg, inFlightTask);
                    headersAndPayload.retain();
                    // sendAsync can complete its callback before returning.
                    handedToProducer = true;
                    recordSendStarted();
                    try {
                        producer.sendAsync(msg, callback);
                    } catch (Throwable error) {
                        recordPublishFailure(error);
                        throw error;
                    }
                    atLeastOneMessageSentForReplication = true;
                }
            } catch (Throwable e) {
                log.error().exception(e).log("Unexpected exception in replication task");
                skipRemainingMessages = true;
                delayReadRetry();
                beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding.Failed_Publishing);
                doRewindCursor(false);
            } finally {
                if (!handedToProducer) {
                    inFlightTask.incCompletedEntries();
                    discardEntry(entry, msg);
                }
            }
        }
        return atLeastOneMessageSentForReplication;
    }
}
