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
package org.apache.pulsar.compaction;

import static com.google.common.base.Preconditions.checkArgument;
import com.google.common.annotations.Beta;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.pulsar.broker.service.persistent.CursorReadGuard;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.Nullable;

public class CompactedTopicUtils {

    @Beta
    public static CompletableFuture<List<Entry>> asyncReadCompactedEntries(
            TopicCompactionService topicCompactionService, ManagedCursor cursor, int maxEntries,
            long bytesToRead, Position maxReadPosition, boolean readFromEarliest, boolean wait) {
        return asyncReadCompactedEntries(topicCompactionService, cursor, maxEntries, bytesToRead, maxReadPosition,
                readFromEarliest, wait, null, null);
    }

    /**
     * Read the next entries of a compacted-topic reader.
     *
     * <p>Positions up to the compaction horizon are read from the compacted ledger, later positions from the
     * original ledger. A reader that has already moved on to the original ledger must stay there even when a later
     * compaction moves the horizon past its read position, or it would skip the messages compaction removed since,
     * tombstones included. As in the original ledger, the entries that the cursor acknowledged individually are
     * skipped.
     *
     * @param originalLedgerReadPosition the position from which this reader has been reading the original ledger,
     *                                   or {@code null}. Positions at or after it are read from the original ledger
     *                                   while it is still retained there.
     * @param onOriginalLedgerRead called with the position from which the reader moves on to the original ledger,
     *                             when a read finishes the compacted snapshot or reads the original ledger; may be
     *                             {@code null}
     */
    @Beta
    public static CompletableFuture<List<Entry>> asyncReadCompactedEntries(
            TopicCompactionService topicCompactionService, ManagedCursor cursor, int maxEntries,
            long bytesToRead, Position maxReadPosition, boolean readFromEarliest, boolean wait,
            @Nullable Position originalLedgerReadPosition, @Nullable Consumer<Position> onOriginalLedgerRead) {
        return asyncReadCompactedEntries(topicCompactionService, cursor, maxEntries, bytesToRead, maxReadPosition,
                readFromEarliest, wait, originalLedgerReadPosition, onOriginalLedgerRead,
                CursorReadGuard.capture(cursor));
    }

    /** Use the same generation at admission, when advancing the compacted read and at dispatcher completion. */
    @Beta
    public static CompletableFuture<List<Entry>> asyncReadCompactedEntries(
            TopicCompactionService topicCompactionService, ManagedCursor cursor, int maxEntries,
            long bytesToRead, Position maxReadPosition, boolean readFromEarliest, boolean wait,
            @Nullable Position originalLedgerReadPosition, @Nullable Consumer<Position> onOriginalLedgerRead,
            Object generation) {
        Objects.requireNonNull(topicCompactionService);
        Objects.requireNonNull(cursor);
        checkArgument(maxEntries > 0);

        final Position expected = cursor.getReadPosition();
        final Position readPosition = readFromEarliest ? PositionFactory.EARLIEST : expected;

        // Fall back to the compacted ledger only if retention removed unread entries.
        Position reached = originalLedgerReadPosition;
        if (reached != null && readPosition.compareTo(reached) > 0) {
            reached = readPosition;
        }
        final Position originalLedgerLimit = reached == null ? null : originalLedgerLimit(cursor, reached);
        if (originalLedgerLimit != null && readPosition.compareTo(originalLedgerLimit) >= 0) {
            return CursorReadGuard.readEntries(cursor, generation, maxEntries, bytesToRead, maxReadPosition, wait);
        }

        CompletableFuture<Position> lastCompactedPositionFuture = topicCompactionService.getLastCompactedPosition();

        return lastCompactedPositionFuture.thenCompose(lastCompactedPosition -> {
            if (!CursorReadGuard.isCurrent(cursor, generation)) {
                return CompletableFuture.completedFuture(List.of());
            }
            if (lastCompactedPosition == null
                    || readPosition.compareTo(
                    lastCompactedPosition.getLedgerId(), lastCompactedPosition.getEntryId()) > 0) {
                // The horizon lookup may outlive a rewind. Admission to the original ledger must be conditional too.
                var read = CursorReadGuard.readEntries(cursor, generation, maxEntries, bytesToRead,
                        maxReadPosition, wait);
                return onOriginalLedgerRead == null ? read : read.thenApply(entries -> {
                    if (!CursorReadGuard.isCurrent(cursor, generation)) {
                        EntryImpl.releaseDiscarded(entries);
                        return List.of();
                    }
                    notifyIfPastHorizon(expected, lastCompactedPosition, onOriginalLedgerRead, entries);
                    return entries;
                });
            }

            int numberOfEntriesToRead = cursor.applyMaxSizeCap(maxEntries, bytesToRead);

            return topicCompactionService.readCompactedEntries(readPosition, numberOfEntriesToRead)
                    .thenApply(entries -> {
                        if (!CursorReadGuard.isCurrent(cursor, generation)) {
                            EntryImpl.releaseDiscarded(entries);
                            return List.of();
                        }
                        if (CollectionUtils.isEmpty(entries)) {
                            Position seekToPosition = lastCompactedPosition.getNext();
                            if (originalLedgerLimit != null && seekToPosition.compareTo(originalLedgerLimit) > 0) {
                                seekToPosition = originalLedgerLimit;
                            }
                            if (readPosition.compareTo(seekToPosition.getLedgerId(), seekToPosition.getEntryId()) > 0) {
                                seekToPosition = readPosition;
                            }
                            if (CursorReadGuard.advanceCompactedRead(cursor, generation, expected, seekToPosition,
                                    false, 0, 0)) {
                                notifyIfPastHorizon(seekToPosition, lastCompactedPosition, onOriginalLedgerRead,
                                        entries);
                            }
                            return entries;
                        }

                        List<Entry> result = entries;
                        if (originalLedgerLimit != null
                                && entries.get(entries.size() - 1).getPosition().compareTo(originalLedgerLimit) >= 0) {
                            // The reader already went past this point on the original ledger: continue there.
                            result = new ArrayList<>(entries.size());
                            for (Entry entry : entries) {
                                if (entry.getPosition().compareTo(originalLedgerLimit) < 0) {
                                    result.add(entry);
                                } else {
                                    entry.release();
                                }
                            }
                            if (result.isEmpty()) {
                                CursorReadGuard.advanceCompactedRead(cursor, generation, expected, originalLedgerLimit,
                                        true, 0, 0);
                                return result;
                            }
                        }

                        Position nextPosition = result.get(result.size() - 1).getPosition().getNext();
                        result = removeIndividuallyAcknowledged(cursor, result);

                        long entriesSize = 0;
                        for (Entry entry : result) {
                            entriesSize += entry.getLength();
                        }
                        if (!CursorReadGuard.advanceCompactedRead(cursor, generation, expected, nextPosition,
                                true, result.size(), entriesSize)) {
                            EntryImpl.releaseDiscarded(result);
                            return List.of();
                        }
                        notifyIfPastHorizon(nextPosition, lastCompactedPosition, onOriginalLedgerRead, result);
                        return result;
                    });
        });
    }

    // Unlike the reads of the original ledger, the reads of the compacted ledger don't skip the entries that the
    // subscription acknowledged individually. The entries up to the mark-delete position stay: a read from the
    // earliest position, such as the compactor's, must return them.
    private static List<Entry> removeIndividuallyAcknowledged(ManagedCursor cursor, List<Entry> entries) {
        Position markDeletePosition = cursor.getMarkDeletedPosition();
        List<Entry> result = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            if (cursor.isMessageDeleted(entry.getPosition())
                    && entry.getPosition().compareTo(markDeletePosition) > 0) {
                entry.release();
            } else {
                result.add(entry);
            }
        }
        return result;
    }

    // The snapshot ends when the cursor moves past the horizon: the next read goes to the original ledger.
    private static void notifyIfPastHorizon(Position position, @Nullable Position horizon,
                                            @Nullable Consumer<Position> onOriginalLedgerRead, List<Entry> entries) {
        if (onOriginalLedgerRead != null && (horizon == null || position.compareTo(horizon) > 0)) {
            try {
                onOriginalLedgerRead.accept(position);
            } catch (Throwable error) {
                // A failed notification completes the read exceptionally, so the caller never owns the batch.
                EntryImpl.releaseDiscarded(entries);
                throw FutureUtil.wrapToCompletionException(error);
            }
        }
    }

    private static Position originalLedgerLimit(ManagedCursor cursor, Position position) {
        Position lastTrimmed = cursor.getManagedLedger().getLastTrimmedPosition();
        Position firstPosition = cursor.getManagedLedger().getFirstPosition();
        // With only an empty current ledger left, getFirstPosition() can report the last confirmed ledger
        // with entry id -1 even after it was trimmed.
        if ((lastTrimmed == null || position.compareTo(lastTrimmed) > 0)
                && (firstPosition == null || position.compareTo(firstPosition) > 0)) {
            return position;
        }
        if (lastTrimmed == null) {
            return null;
        }
        // On redelivery, read only the trimmed prefix from the snapshot. The retained log can contain
        // tombstones that a later compaction removed.
        if (lastTrimmed.getEntryId() == Long.MAX_VALUE) {
            // A source update can restore all or part of a shadow's locally trimmed prefix.
            Long retained = cursor.getManagedLedger().getLedgersInfo().ceilingKey(position.getLedgerId());
            if (retained == null) {
                return null;
            }
            return retained == position.getLedgerId() ? position : PositionFactory.create(retained, 0);
        }
        return lastTrimmed.getNext();
    }
}
