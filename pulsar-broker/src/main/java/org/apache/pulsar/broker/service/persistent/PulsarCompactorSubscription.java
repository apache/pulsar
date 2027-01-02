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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.broker.service.AbstractBaseDispatcher.checkAndApplyReachedEndOfTopicOrTopicMigration;
import io.github.merlimat.slog.Logger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.util.Errors;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.CompactedTopic;
import org.apache.pulsar.compaction.CompactedTopicContext;
import org.apache.pulsar.compaction.CompactedTopicImpl;
import org.apache.pulsar.compaction.Compactor;

public class PulsarCompactorSubscription extends PersistentSubscription {

    private static final Logger LOG = Logger.get(PulsarCompactorSubscription.class);
    protected final Logger log;

    private final CompactedTopic compactedTopic;

    // Compacted ledgers that were replaced in memory by a compaction whose mark-delete failed. The stored cursor may
    // still reference them, so they can only be deleted after a later mark-delete was persisted.
    private final Queue<Long> replacedLedgers = new ConcurrentLinkedQueue<>();

    public PulsarCompactorSubscription(PersistentTopic topic, CompactedTopic compactedTopic,
                                       String subscriptionName, ManagedCursor cursor) {
        super(topic, subscriptionName, cursor, false);
        this.log = LOG.with().ctx(super.log).build();
        checkArgument(subscriptionName.equals(Compactor.COMPACTION_SUBSCRIPTION));
        this.compactedTopic = compactedTopic;

        // Avoid compactor cursor to cause entries to be cached
        this.cursor.setAlwaysInactive();

        Map<String, Long> properties = cursor.getProperties();
        if (properties.containsKey(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY)) {
            long compactedLedgerId = properties.get(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY);
            compactedTopic.newCompactedLedger(cursor.getMarkDeletedPosition(), compactedLedgerId)
                    .thenAccept(previousContext -> {
                        if (previousContext != null) {
                            compactedTopic.deleteCompactedLedger(previousContext.getLedger().getId());
                        }
                    });
        }
    }

    /**
     * The compactor owns this cursor, so it can never be replicated. Disabling still works, so that a replicated
     * status that was set before is removed from the cursor properties.
     */
    @Override
    public Optional<String> getReplicatedStatusRejectionReason() {
        return Optional.of("Cannot enable replicated subscriptions on the compaction subscription");
    }

    @Override
    public CompletableFuture<Void> acknowledgeMessageAsync(List<Position> positions, AckType ackType,
                                                           Map<String, Long> properties) {
        checkArgument(ackType == AckType.Cumulative);
        checkArgument(positions.size() == 1);
        checkArgument(properties.containsKey(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY));
        long compactedLedgerId = properties.get(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY);
        CompletableFuture<Void> completionFuture = new CompletableFuture<>();

        Position position = positions.get(0);

        log.debug()
                .attr("position", position)
                .log("Cumulative ack on compactor subscription");

        // The newCompactedLedger must be called at the first step because we need to ensure the reader can read
        // complete data from compacted Ledger, otherwise, if the original ledger been deleted the reader cursor
        // might move to a subsequent original ledger if `compactionHorizon` have not updated, this will lead to
        // the reader skips compacted data at that time, after the `compactionHorizon` updated, the reader able
        // to read the complete compacted data again.
        // And we can only delete the previous ledger after the mark delete succeed, otherwise we will loss the
        // compacted data if mark delete failed.
        compactedTopic.newCompactedLedger(position, compactedLedgerId).thenAccept(previousContext -> {
            // Take only the ledgers replaced so far. If an overlapping acknowledgment fails, it adds the ledger that
            // this mark-delete stores.
            List<Long> earlierLedgers = drainReplacedLedgers();
            Position persistedPosition = cursor.getPersistentMarkDeletedPosition();
            cursor.asyncMarkDelete(position, properties, new MarkDeleteCallback() {
                @Override
                public void markDeleteComplete(Object ctx) {
                    log.debug()
                            .attr("position", position)
                            .log("Mark deleted messages until position on compactor subscription");
                    // A throttled mark-delete completes without being persisted. The stored cursor may then still
                    // reference one of the earlier ledgers.
                    if (isPersisted(position, persistedPosition)) {
                        earlierLedgers.forEach(compactedTopic::deleteCompactedLedger);
                    } else {
                        replacedLedgers.addAll(earlierLedgers);
                    }
                    if (previousContext != null) {
                        compactedTopic.deleteCompactedLedger(previousContext.getLedger().getId());
                    }
                    completionFuture.complete(null);
                }

                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                    // TODO: cut consumer connection on markDeleteFailed
                    log.debug()
                            .exception(exception)
                            .log("Failed to mark delete for position on compactor subscription");
                    replacedLedgers.addAll(earlierLedgers);
                    if (previousContext != null) {
                        replacedLedgers.add(previousContext.getLedger().getId());
                    }
                    completionFuture.completeExceptionally(exception);
                }
            }, null);
        }).exceptionally(ex -> {
            completionFuture.completeExceptionally(ex);
            return null;
        });

        if (topic.getManagedLedger().isTerminationComplete() && !cursor.hasBacklog(false)) {
            // Notify all consumer that the end of topic was reached
            checkAndApplyReachedEndOfTopicOrTopicMigration(topic, dispatcher.getConsumers());
        }

        return completionFuture;
    }

    /**
     * Checks whether the stored mark-delete position advanced to the given position since {@code previouslyPersisted}
     * was read. If the position was already stored before, this can't tell and returns false.
     */
    private boolean isPersisted(Position position, Position previouslyPersisted) {
        Position persisted = cursor.getPersistentMarkDeletedPosition();
        return persisted != null && persisted.compareTo(position) >= 0
                && (previouslyPersisted == null || previouslyPersisted.compareTo(position) < 0);
    }

    private List<Long> drainReplacedLedgers() {
        List<Long> ledgers = new ArrayList<>();
        Long ledgerId;
        while ((ledgerId = replacedLedgers.poll()) != null) {
            ledgers.add(ledgerId);
        }
        return ledgers;
    }

    CompletableFuture<Void> cleanCompactedLedger() {
        // The cursor was deleted, so nothing references these ledgers any more.
        drainReplacedLedgers().forEach(compactedTopic::deleteCompactedLedger);
        final CompletableFuture<CompactedTopicContext> compactedTopicContextFuture;
        synchronized (compactedTopic) {
            compactedTopicContextFuture = ((CompactedTopicImpl) compactedTopic).getCompactedTopicContextFuture();
            // The subscription was explicitly deleted. Clear its registration even if the ledger
            // could not be opened, before another compaction can install a replacement context.
            ((CompactedTopicImpl) compactedTopic).reset();
        }
        if (compactedTopicContextFuture != null) {
            return compactedTopicContextFuture.thenCompose(context -> {
                long compactedLedgerId = context.getLedger().getId();
                return compactedTopic.deleteCompactedLedger(compactedLedgerId);
            }).exceptionallyCompose(ex -> {
                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                if (cause instanceof BKException bkException
                        && Errors.isNoSuchLedgerExistsException(bkException.getCode())) {
                    return CompletableFuture.completedFuture(null);
                }
                return CompletableFuture.failedFuture(cause);
            });
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }
}
