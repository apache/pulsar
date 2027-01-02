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
package org.apache.bookkeeper.mledger;

import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.readEntries;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import lombok.CustomLog;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.Nullable;

/**
 * The task to perform replay on the whole managed ledger from a given position.
 */
@RequiredArgsConstructor
@CustomLog
public class ManagedLedgerReplayTask {

    private final String name;
    private final Executor executor; // run user-provided processor on entry
    private final int maxEntriesPerRead;
    @Getter // NOTE: the getter must be called in the callback of `replay` for thread safety
    private int numEntriesProcessed = 0;

    /**
     * Is notified of the entries that a replay skips because they can't be read.
     */
    @FunctionalInterface
    public interface SkippedEntriesListener {

        /**
         * @param first the position of the first skipped entry
         * @param last the position of the last skipped entry, which is in the same ledger
         * @param error the failure of the read
         */
        void entriesSkipped(Position first, Position last, Throwable error);
    }

    /**
     * This method will read entries from `cursor` until the last confirmed entry. `processor` will be applied on each
     * entry.
     *
     * @param cursor the managed cursor to read entries
     * @param processor the user-provided processor that accepts the position and data buffer of the entry
     * @return the future of the optional last position processed:
     *         1. If there is no more entry to read, return an empty optional.
     *         2. Otherwise, if no exception was thrown, it will always be the position of the last entry.
     *         3. If any exception is thrown from {@link EntryProcessor#process}, it will be the position of the last
     *            entry that has been processed successfully.
     *         4. If an unexpected exception is thrown, the future will complete exceptionally.
     * @apiNote The implementation of `processor` should not call `release()` on the buffer because this method will
     *          eventually release the buffer after it's processed.
     */
    public CompletableFuture<Optional<Position>> replay(ManagedCursor cursor, EntryProcessor processor) {
        return replay(cursor, processor, null);
    }

    /**
     * Same as {@link #replay(ManagedCursor, EntryProcessor)}, but if
     * {@link ManagedLedgerConfig#isLedgerForceRecovery()} is enabled, a failure to read entries doesn't fail the
     * replay: the rest of the ledger that can't be read is skipped, and the replay continues with the next ledger.
     *
     * @param skippedEntriesListener notified of each range of skipped entries. If it's null, no entries are skipped
     */
    public CompletableFuture<Optional<Position>> replay(ManagedCursor cursor, EntryProcessor processor,
                                                        @Nullable SkippedEntriesListener skippedEntriesListener) {
        try {
            numEntriesProcessed = 0;
            cursor.setAlwaysInactive(); // don't cache the replayed entries
            if (!cursor.hasMoreEntries()) {
                return CompletableFuture.completedFuture(Optional.empty());
            }
            return readAndProcess(cursor, null, processor, skippedEntriesListener);
        } catch (Throwable throwable) {
            return CompletableFuture.failedFuture(throwable);
        }
    }

    private CompletableFuture<Optional<Position>> readAndProcess(
            ManagedCursor cursor, @Nullable Position lastProcessedPosition, EntryProcessor processor,
            @Nullable SkippedEntriesListener skippedEntriesListener) {
        var readFuture = readEntries(cursor, maxEntriesPerRead, PositionFactory.LATEST);
        if (skippedEntriesListener != null) {
            readFuture = readFuture.exceptionallyAsync(error -> {
                skipUnreadableEntries(cursor, skippedEntriesListener, error);
                return List.of();
            }, executor);
        }
        return readFuture.thenComposeAsync(entries -> {
            try {
                Position processedPosition = lastProcessedPosition;
                for (final var entry : entries) {
                    final var position = entry.getPosition();
                    final var buffer = entry.getDataBuffer();
                    // Pass a duplicated buffer to `processor` in case the buffer is retained and stored somewhere else
                    // and then process all buffers in batch.
                    try {
                        processor.process(position, buffer);
                    } catch (Throwable throwable) {
                        log.error().attr("name", name)
                                .attr("position", position)
                                .exception(throwable)
                                .log("Failed to process entry");
                        return CompletableFuture.completedFuture(Optional.ofNullable(processedPosition));
                    }
                    // It does not need to be atomic because the update happens before the future completes
                    numEntriesProcessed++;
                    processedPosition = position;
                }
                if (cursor.hasMoreEntries()) {
                    return readAndProcess(cursor, processedPosition, processor, skippedEntriesListener);
                } else {
                    return CompletableFuture.completedFuture(Optional.ofNullable(processedPosition));
                }
            } finally {
                entries.forEach(Entry::release);
            }
        }, executor);
    }

    /**
     * Moves the cursor past the ledger that can't be read, or rethrows the error if the entries must not be skipped.
     */
    private static void skipUnreadableEntries(ManagedCursor cursor, SkippedEntriesListener skippedEntriesListener,
                                              Throwable error) {
        final var ledger = cursor.getManagedLedger();
        if (!isUnreadable(FutureUtil.unwrapCompletionException(error))
                || !ledger.getConfig().isLedgerForceRecovery()) {
            throw FutureUtil.wrapToCompletionException(error);
        }
        final var readPosition = cursor.getReadPosition();
        final var lastPosition = ledger.getLastConfirmedEntry();
        // The read starts from the next ledger if the one of the read position doesn't exist anymore
        final var ledgerInfo = ledger.getLedgersInfo().ceilingEntry(readPosition.getLedgerId());
        if (ledgerInfo == null || ledgerInfo.getKey() > lastPosition.getLedgerId()) {
            throw FutureUtil.wrapToCompletionException(error);
        }
        // Skip the rest of the ledger, not only the entries of the failed read. If its bookies are lost, each further
        // read of the ledger can fail only after a timeout, and a topic load that waits for the replay would time out.
        final long ledgerId = ledgerInfo.getKey();
        final var first = ledgerId == readPosition.getLedgerId() ? readPosition : PositionFactory.create(ledgerId, 0);
        final var last = ledgerId == lastPosition.getLedgerId() ? lastPosition
                : PositionFactory.create(ledgerId, ledgerInfo.getValue().getEntries() - 1);
        cursor.seek(ledger.getNextValidPosition(last));
        if (first.compareTo(last) <= 0) {
            skippedEntriesListener.entriesSkipped(first, last, error);
        }
    }

    /**
     * Whether the failure means that the entries can't be read, and not that the ledger or the cursor was closed, or
     * that the read was throttled.
     */
    private static boolean isUnreadable(Throwable error) {
        return error instanceof ManagedLedgerException
                && !(error instanceof ManagedLedgerFencedException
                || error instanceof ManagedLedgerAlreadyClosedException
                || error instanceof CursorAlreadyClosedException
                || error instanceof TooManyRequestsException);
    }
}
