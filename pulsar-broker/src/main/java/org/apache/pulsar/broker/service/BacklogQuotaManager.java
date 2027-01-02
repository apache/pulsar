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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.pulsar.compaction.Compactor.COMPACTION_SUBSCRIPTION;
import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.PersistentTopicMetrics.BacklogQuotaMetrics;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.impl.BacklogQuotaImpl;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;

@CustomLog
public class BacklogQuotaManager {
    @Getter
    private final BacklogQuotaImpl defaultQuota;
    private final NamespaceResources namespaceResources;

    @SuppressWarnings("deprecation")
    public BacklogQuotaManager(PulsarService pulsar) {
        double backlogQuotaGB = pulsar.getConfiguration().getBacklogQuotaDefaultLimitGB();
        this.defaultQuota = BacklogQuotaImpl.builder()
                .limitSize(backlogQuotaGB > 0 ? (long) (backlogQuotaGB * BacklogQuotaImpl.BYTES_IN_GIGABYTE)
                        : pulsar.getConfiguration().getBacklogQuotaDefaultLimitBytes())
                .limitTime(pulsar.getConfiguration().getBacklogQuotaDefaultLimitSecond())
                .retentionPolicy(pulsar.getConfiguration().getBacklogQuotaDefaultRetentionPolicy())
                .build();
        this.namespaceResources = pulsar.getPulsarResources().getNamespaceResources();
    }

    public BacklogQuotaImpl getBacklogQuota(NamespaceName namespace, BacklogQuotaType backlogQuotaType) {
        try {
            if (namespaceResources == null) {
                log.warn()
                        .attr("namespace", namespace)
                        .log("Failed to read policies data from metadata store because namespaceResources is null."
                                + "default backlog quota will be applied: namespace");
                return this.defaultQuota;
            } else {
                return namespaceResources.getPolicies(namespace)
                        .map(p -> (BacklogQuotaImpl) p.backlog_quota_map
                                .getOrDefault(backlogQuotaType, defaultQuota))
                        .orElse(defaultQuota);
            }
        } catch (MetadataStoreException e) {
            log.warn()
                    .attr("namespace", namespace)
                    .exception(e)
                    .log("Failed to read policies data from metadata store,"
                            + "will apply the default backlog quota: namespace");
            return this.defaultQuota;
        }
    }

    /**
     * Handle exceeded size backlog by using policies set in the zookeeper for given topic.
     *
     * @param persistentTopic Topic on which backlog has been exceeded
     */
    public void handleExceededBacklogQuota(PersistentTopic persistentTopic, BacklogQuotaType backlogQuotaType,
                                           boolean preciseTimeBasedBacklogQuotaCheck) {
        if (persistentTopic.isFenced() || persistentTopic.isClosingOrDeleting()) {
            // Skip quota handling on a topic that is temporarily unavailable or being torn down.
            // For close/delete, mutating cursors here can contend with the teardown path.
            log.debug()
                    .attr("topic", persistentTopic.getName())
                    .attr("backlogQuotaType", backlogQuotaType)
                    .log("Skipping backlog-quota eviction on fenced/closing topic");
            return;
        }
        BacklogQuota quota = persistentTopic.getBacklogQuota(backlogQuotaType);
        BacklogQuotaMetrics topicBacklogQuotaMetrics =
                persistentTopic.getPersistentTopicMetrics().getBacklogQuotaMetrics();
        log.info()
                .attr("backlogQuotaType", backlogQuotaType)
                .attr("topic", persistentTopic.getName())
                .attr("policy", quota.getPolicy())
                .log("Backlog quota type exceeded for topic. Applying policy");
        switch (quota.getPolicy()) {
            case consumer_backlog_eviction:
                // Only compaction can safely advance its cursor. Request it even below the normal
                // threshold when this cursor holds the oldest backlog (including ties).
                PersistentSubscription compaction = persistentTopic.getSubscription(COMPACTION_SUBSCRIPTION);
                if (compaction != null) {
                    ManagedCursor oldest = persistentTopic.getManagedLedger().getSlowestConsumer();
                    if (oldest != null && compaction.getCursor().getMarkDeletedPosition()
                            .compareTo(oldest.getMarkDeletedPosition()) <= 0) {
                        persistentTopic.checkCompactionForBacklogQuota();
                    }
                }
                switch (backlogQuotaType) {
                    case destination_storage:
                        if (dropBacklogForSizeLimit(persistentTopic, quota)) {
                            topicBacklogQuotaMetrics.recordSizeBasedBacklogEviction();
                        }
                        break;
                    case message_age:
                        if (dropBacklogForTimeLimit(persistentTopic, quota, preciseTimeBasedBacklogQuotaCheck)) {
                            topicBacklogQuotaMetrics.recordTimeBasedBacklogEviction();
                        }
                        break;
                    default:
                        break;
                }
                break;
            case producer_exception:
            case producer_request_hold:
                if (!advanceSlowestSystemCursor(persistentTopic)) {
                    // The slowest is not a system cursor. Disconnecting producers to put backpressure.
                    disconnectProducers(persistentTopic);
                }
                break;
            default:
                break;
        }
    }

    boolean shouldCheckAgeAfterSizeEviction(PersistentTopic topic) {
        if (topic.isFenced() || shouldStopEvictionOnTopicClose(topic)) {
            return false;
        }
        BacklogQuota sizeQuota = topic.getBacklogQuota(BacklogQuotaType.destination_storage);
        boolean evictByAge = topic.getBacklogQuota(BacklogQuotaType.message_age).getPolicy()
                == BacklogQuota.RetentionPolicy.consumer_backlog_eviction;
        if (sizeQuota.getPolicy() != BacklogQuota.RetentionPolicy.consumer_backlog_eviction) {
            // Producer backpressure leaves the subscription backlog intact. Allow age eviction to clear it.
            return evictByAge;
        }
        if (topic.getSubscription(COMPACTION_SUBSCRIPTION) == null) {
            return false;
        }
        ManagedLedger ledger = topic.getManagedLedger();
        ManagedCursor oldest = ledger.getSlowestConsumer();
        if (oldest == null || !PersistentTopic.isCompactionSubscription(oldest.getName())) {
            return false;
        }
        // Producer policies do not evict messages and need not wait for size eviction to finish.
        if (!evictByAge) {
            return true;
        }
        ManagedCursor evictable = slowestEvictableCursor(ledger);
        return evictable != null && ledger.getEstimatedBacklogSize(evictable.getMarkDeletedPosition())
                <= sizeQuota.getLimitSize();
    }

    private static ManagedCursor slowestEvictableCursor(ManagedLedger ledger) {
        ManagedCursor slowest = ledger.getSlowestConsumer();
        if (slowest == null || !PersistentTopic.isCompactionSubscription(slowest.getName())) {
            return slowest;
        }
        // Match the managed ledger's ordering, which excludes non-durable cursors.
        slowest = null;
        for (ManagedCursor cursor : ledger.getCursors()) {
            if (cursor.isDurable() && !PersistentTopic.isCompactionSubscription(cursor.getName())
                    && (slowest == null || cursor.getMarkDeletedPosition()
                            .compareTo(slowest.getMarkDeletedPosition()) < 0)) {
                slowest = cursor;
            }
        }
        return slowest;
    }

    /**
     * Drop the backlog on the topic.
     *
     * @param persistentTopic
     *            The topic from which backlog should be dropped
     * @param quota
     *            Backlog quota set for the topic
     * @return true if a size eviction was attempted
     */
    private boolean dropBacklogForSizeLimit(PersistentTopic persistentTopic, BacklogQuota quota) {
        long targetSize = computeEvictionTarget(quota.getLimitSize());

        ManagedLedger mLedger = persistentTopic.getManagedLedger();
        ManagedCursor previousSlowestConsumer = null;
        while (true) {
            // Get the slowest consumer for this managed ledger and save the ledger id of the marked delete position of
            // slowest consumer. Calculate the factor which is used in calculating number of messages to be skipped.
            ManagedCursor slowestConsumer = slowestEvictableCursor(mLedger);
            if (slowestConsumer == null) {
                log.debug().attr("topic", persistentTopic.getName()).log("Slowest consumer is null");
                break;
            }

            // Compaction may keep the topic over quota after all other cursors have caught up.
            long backlogSize = mLedger.getEstimatedBacklogSize(slowestConsumer.getMarkDeletedPosition());
            log.debug()
                    .attr("topic", persistentTopic.getName())
                    .attr("targetSize", targetSize)
                    .attr("quotaLimit", quota.getLimitSize())
                    .attr("backlogSize", backlogSize)
                    .log("Target size for quota limit");
            if (backlogSize <= targetSize) {
                break;
            }

            if (slowestConsumer == previousSlowestConsumer) {
                log.info()
                        .attr("topic", persistentTopic.getName())
                        .attr("targetSize", targetSize)
                        .attr("quotaLimit", quota.getLimitSize())
                        .attr("backlogSize", backlogSize)
                        .log("Cursors not progressing");
                break;
            }

            if (PersistentTopic.isDedupCursorName(slowestConsumer.getName())) {
                beforeBacklogQuotaCursorMutation(persistentTopic);
                if (shouldStopEvictionOnTopicClose(persistentTopic)) {
                    return previousSlowestConsumer != null;
                }
                if (!advanceDedupCursor(persistentTopic)) {
                    break;
                }
                previousSlowestConsumer = slowestConsumer;
                continue;
            }

            // Calculate number of messages to be skipped using the current backlog and the skip factor.
            long entriesInBacklog = slowestConsumer.getNumberOfEntriesInBacklog(false);

            int messagesToSkip = computeEntriesToEvict(
                    backlogSize,
                    quota.getLimitSize(),
                    entriesInBacklog);

            try {
                // If there are no messages to skip, break out of the loop
                if (messagesToSkip == 0) {
                    log.debug().attr("slowestConsumer", slowestConsumer).log("no messages to skip for");
                    break;
                }
                beforeBacklogQuotaCursorMutation(persistentTopic);
                if (shouldStopEvictionOnTopicClose(persistentTopic)) {
                    return previousSlowestConsumer != null;
                }
                log.debug()
                        .attr("topic", persistentTopic.getName())
                        .attr("messagesToSkip", messagesToSkip)
                        .attr("consumer", slowestConsumer.getName())
                        .attr("entriesInBacklog", entriesInBacklog)
                        .log("Skipping messages on slowest consumer having backlog entries");
                slowestConsumer.skipEntries(messagesToSkip, IndividualDeletedEntries.Include);
                markDeletePositionMoveForward(persistentTopic, slowestConsumer);
            } catch (Exception e) {
                log.error()
                        .attr("topic", persistentTopic.getName())
                        .attr("messagesToSkip", messagesToSkip)
                        .attr("consumer", slowestConsumer.getName())
                        .exception(e)
                        .log("Error skipping messages from slowest consumer");
            }

            previousSlowestConsumer = slowestConsumer;
        }
        return previousSlowestConsumer != null;
    }

    /**
     * Drop the backlog on the topic.
     *
     * @param persistentTopic
     *            The topic from which backlog should be dropped
     * @param quota
     *            Backlog quota set for the topic
     * @return true if eviction was started for an eligible subscription
     */
    private boolean dropBacklogForTimeLimit(PersistentTopic persistentTopic, BacklogQuota quota,
                                            boolean preciseTimeBasedBacklogQuotaCheck) {
        // If enabled precise time based backlog quota check, will expire message based on the timeBaseQuota
        if (preciseTimeBasedBacklogQuotaCheck) {
            int target = (int) computeEvictionTarget(quota.getLimitTime());

            log.debug()
                    .attr("topic", persistentTopic.getName())
                    .attr("target", target)
                    .log("target backlog expire time is");

            boolean expiryStarted = false;
            for (var entry : persistentTopic.getSubscriptions().entrySet()) {
                if (!PersistentTopic.isCompactionSubscription(entry.getKey())) {
                    expiryStarted |= entry.getValue().getExpiryMonitor().expireMessages(target);
                }
            }
            return expiryStarted;
        } else {
            // If disabled precise time based backlog quota check, will try to remove whole ledger from cursor's backlog
            long currentMillis = persistentTopic.getManagedLedger().getConfig().getClock().millis();
            ManagedLedger mLedger = persistentTopic.getManagedLedger();
            boolean cursorAdvanced = false;
            try {
                for (; ; ) {
                    ManagedCursor slowestConsumer = slowestEvictableCursor(mLedger);
                    if (slowestConsumer == null) {
                        break;
                    }
                    if (PersistentTopic.isDedupCursorName(slowestConsumer.getName())) {
                        beforeBacklogQuotaCursorMutation(persistentTopic);
                        if (shouldStopEvictionOnTopicClose(persistentTopic)) {
                            return cursorAdvanced;
                        }
                        Position markDeleteBeforeSnapshot = slowestConsumer.getMarkDeletedPosition();
                        if (!advanceDedupCursor(persistentTopic)
                                || slowestConsumer.getMarkDeletedPosition().equals(markDeleteBeforeSnapshot)) {
                            break;
                        }
                        cursorAdvanced = true;
                        continue;
                    }
                    Position oldestPosition = slowestConsumer.getMarkDeletedPosition();
                    log.debug()
                            .attr("name", slowestConsumer.getName())
                            .attr("oldestPosition", oldestPosition)
                            .attr("readPosition", slowestConsumer.getReadPosition())
                            .log("slowest consumer mark delete position is, read position is");
                    ManagedLedgerInfo.LedgerInfo ledgerInfo =
                        mLedger.getLedgerInfo(oldestPosition.getLedgerId()).get();
                    if (ledgerInfo == null) {
                        long ledgerId = mLedger.getLedgersInfo().ceilingKey(oldestPosition.getLedgerId() + 1);
                        Position nextPosition = PositionFactory.create(ledgerId, -1);
                        beforeBacklogQuotaCursorMutation(persistentTopic);
                        if (shouldStopEvictionOnTopicClose(persistentTopic)) {
                            return cursorAdvanced;
                        }
                        slowestConsumer.markDelete(nextPosition, null);
                        cursorAdvanced = true;
                        markDeletePositionMoveForward(persistentTopic, slowestConsumer);
                        continue;
                    }
                    // Timestamp only > 0 if ledger has been closed
                    if (ledgerInfo.getTimestamp() > 0
                        && currentMillis - ledgerInfo.getTimestamp() > SECONDS.toMillis(quota.getLimitTime())) {
                        // skip whole ledger for the slowest cursor
                        long ledgerId = mLedger.getLedgersInfo().ceilingKey(oldestPosition.getLedgerId() + 1);
                        Position nextPosition = PositionFactory.create(ledgerId, -1);
                        if (!nextPosition.equals(oldestPosition)) {
                            beforeBacklogQuotaCursorMutation(persistentTopic);
                            if (shouldStopEvictionOnTopicClose(persistentTopic)) {
                                return cursorAdvanced;
                            }
                            slowestConsumer.markDelete(nextPosition, null);
                            cursorAdvanced = true;
                            markDeletePositionMoveForward(persistentTopic, slowestConsumer);
                            continue;
                        }
                    }
                    break;
                }
            } catch (Exception e) {
                log.error()
                        .attr("topic", persistentTopic.getName())
                        .attr("consumer", mLedger.getSlowestConsumer().getName())
                        .exception(e)
                        .log("Error resetting cursor for slowest consumer");
            }
            return cursorAdvanced;
        }
    }

    /**
     * Disconnect producers on given topic.
     *
     * @param persistentTopic
     *            The topic on which all producers should be disconnected
     */
    private void disconnectProducers(PersistentTopic persistentTopic) {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        Map<String, Producer> producers = persistentTopic.getProducers();

        producers.values().forEach(producer -> {
            log.info()
                    .attr("producerName", producer.getProducerName())
                    .attr("topic", persistentTopic.getName())
                    .log("Producer has exceeded backlog quota on topic. Disconnecting producer");
            futures.add(producer.disconnect());
        });

        FutureUtil.waitForAll(futures)
                .thenRun(() ->
                        log.info()
                                .attr("topic", persistentTopic.getName())
                                .log("All producers on topic are disconnected"))
                .exceptionally(exception -> {
                    log.error()
                            .attr("topic", persistentTopic.getName())
                            .exceptionMessage(exception)
                            .log("Error in disconnecting producers on topic");
                    return null;
        });
    }

    /**
     * Advances the slowest cursor if that is a system cursor.
     *
     * @param persistentTopic Persistent topic
     * @return true if the slowest cursor is a system cursor
     */
    private boolean advanceSlowestSystemCursor(PersistentTopic persistentTopic) {

        ManagedLedger mLedger = persistentTopic.getManagedLedger();
        ManagedCursor slowestConsumer = mLedger.getSlowestConsumer();
        if (slowestConsumer == null) {
            return false;
        }

        if (PersistentTopic.isDedupCursorName(slowestConsumer.getName())) {
            persistentTopic.getMessageDeduplication().takeSnapshot();
            return true;
        }

        // We may need to check other system cursors here : replicator, compaction
        return false;
    }

    /**
     * Advances the deduplication cursor by storing a snapshot of the persisted sequence IDs at the last confirmed
     * entry, ignoring the periodic snapshot interval. Moving the cursor without the snapshot would lose the sequence
     * IDs that are only stored in the entries behind it.
     *
     * @param persistentTopic Persistent topic
     * @return true if the deduplication cursor was advanced
     */
    private boolean advanceDedupCursor(PersistentTopic persistentTopic) {
        try {
            return persistentTopic.getMessageDeduplication().takeSnapshotForCursorAdvance()
                    .get(30, SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error()
                    .attr("topic", persistentTopic.getName())
                    .exception(e)
                    .log("Interrupted while taking a deduplication snapshot for backlog eviction");
            return false;
        } catch (ExecutionException | TimeoutException e) {
            log.error()
                    .attr("topic", persistentTopic.getName())
                    .exception(e)
                    .log("Error taking a deduplication snapshot for backlog eviction");
            return false;
        }
    }

    /**
     * Invoke {@link Dispatcher#markDeletePositionMoveForward()} for the subscription that owns the given cursor.
     * This ensures pending acks and redelivery state are cleaned up when the cursor is advanced by
     * backlog quota eviction (bypassing the subscription-level wrappers that normally fire this hook).
     *
     * @param persistentTopic the topic
     * @param cursor the cursor that was advanced
     */
    private void markDeletePositionMoveForward(PersistentTopic persistentTopic, ManagedCursor cursor) {
        PersistentSubscription subscription =
                persistentTopic.getSubscriptions().get(Codec.decode(cursor.getName()));
        if (subscription != null && subscription.getDispatcher() != null) {
            subscription.getDispatcher().markDeletePositionMoveForward();
            if (subscription.getCursor() == cursor) {
                subscription.checkEndOfTopic();
            }
        }
    }

    @VisibleForTesting
    protected void beforeBacklogQuotaCursorMutation(PersistentTopic persistentTopic) {
        // No-op.
    }

    private boolean shouldStopEvictionOnTopicClose(PersistentTopic persistentTopic) {
        // Best effort: do not hold the topic lock across blocking cursor I/O.
        if (persistentTopic.isClosingOrDeleting()) {
            log.debug()
                    .attr("topic", persistentTopic.getName())
                    .log("Stopping backlog-quota eviction because topic is closing or deleting");
            return true;
        }
        return false;
    }

    /**
     * Compute the target value after backlog eviction.
     *
     * @param quotaLimit configured quota limit
     * @return target value after eviction
     */
    private static long computeEvictionTarget(long quotaLimit) {
        double factor = 0.9;
        return (long) (factor * quotaLimit);
    }

    /**
     * Compute the number of entries to evict in a single eviction iteration.
     *
     * @param currentValue current backlog value
     * @param quotaLimit configured quota limit
     * @param totalEntries total entries in backlog
     * @return entries to evict
     */
    @VisibleForTesting
    static int computeEntriesToEvict(
            long currentValue, long quotaLimit, long totalEntries) {
        long evictionTarget = computeEvictionTarget(quotaLimit);
        return (int) ((currentValue - evictionTarget)
                * (double) totalEntries / currentValue);
    }
}
