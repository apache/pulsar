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
package org.apache.bookkeeper.mledger.util;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Predicate;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.LedgerNotExistException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.common.classification.InterfaceStability;
import org.jspecify.annotations.Nullable;

/**
 * This util class contains some future-based methods to replace callback-based APIs. With a callback-based API, if any
 * exception is thrown in the callback, the callback will never have a chance to be called. While with a future-based
 * API, if any exception is thrown in future's callback (e.g. `thenApply`), the future will eventually be completed
 * exceptionally. In addition, future-based API is easier for users to switch a different executor to execute the
 * callback (e.g. `thenApplyAsync`).
 *
 * <p>The read adapters complete their futures directly from {@link AsyncCallbacks.ReadEntriesCallback}, without
 * an executor handoff. Non-async continuations may run on the completing thread, or on the attaching thread when the
 * future is already complete. Use an async continuation with an explicit executor when thread affinity is required;
 * do not block a read-completion thread. Adapting a cursor read to a future does not serialize overlapping reads or
 * transfer responsibility for releasing the returned entries away from the caller.
 */
@CustomLog
@InterfaceStability.Evolving
public class ManagedLedgerUtils {

    public static final long NO_MAX_SIZE_LIMIT = -1L;

    public static CompletableFuture<ManagedCursor> openCursor(ManagedLedger ml, String cursorName) {
        final var future = new CompletableFuture<ManagedCursor>();
        ml.asyncOpenCursor(cursorName, new AsyncCallbacks.OpenCursorCallback() {
            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                future.complete(cursor);
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    public static CompletableFuture<List<Entry>> readEntries(ManagedCursor cursor, int numberOfEntriesToRead,
                                                             Position maxPosition) {
        return readEntries(cursor, numberOfEntriesToRead, NO_MAX_SIZE_LIMIT, maxPosition);
    }

    public static CompletableFuture<List<Entry>> readEntries(ManagedCursor cursor, int numberOfEntriesToRead,
                                                             long maxBytes, Position maxPosition) {
        final var future = new CompletableFuture<List<Entry>>();
        cursor.asyncReadEntries(numberOfEntriesToRead, maxBytes, new AsyncCallbacks.ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                future.complete(entries);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null, maxPosition);
        return future;
    }

    public static CompletableFuture<List<Entry>> readEntriesWithSkipOrWait(
            ManagedCursor cursor, int maxEntries, long maxSizeBytes, Position maxPosition,
            @Nullable Predicate<Position> skipCondition) {
        final var future = new CompletableFuture<List<Entry>>();
        cursor.asyncReadEntriesWithSkipOrWait(maxEntries, maxSizeBytes, new AsyncCallbacks.ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                future.complete(entries);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null, maxPosition, skipCondition);
        return future;
    }

    public static CompletableFuture<Void> markDelete(ManagedCursor cursor, Position position,
                                                     Map<String, Long> properties) {
        final var future = new CompletableFuture<Void>();
        cursor.asyncMarkDelete(position, properties, new AsyncCallbacks.MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    /**
     * Reads the timestamp of the first entry after a position. After the mark-delete position of a cursor, it's the
     * oldest entry in the backlog of the cursor.
     *
     * <p>If the data of that entry is lost and "autoSkipNonRecoverableData" is enabled, this takes the next entry that
     * can be read: the first one of the next ledger when the ledger doesn't exist anymore, otherwise the one after the
     * lost entry. The lost data stays in the backlog, since no cursor is moved.
     *
     * @return a future with the timestamp, which is empty if there is no entry to read after the position
     */
    public static CompletableFuture<OptionalLong> readFirstEntryTimestampAfter(ManagedLedger ml, Position position) {
        return readFirstEntryTimestampAfter(ml, position, __ -> { });
    }

    /**
     * Same as {@link #readFirstEntryTimestampAfter(ManagedLedger, Position)}, and also reports the data that is lost.
     * A later read can start after the last reported position, so that it doesn't read all the lost entries again.
     *
     * @param lostDataListener called each time lost data is skipped, with a position up to which all the data after
     *                         the given position is lost. It must not block.
     */
    public static CompletableFuture<OptionalLong> readFirstEntryTimestampAfter(ManagedLedger ml, Position position,
                                                                               Consumer<Position> lostDataListener) {
        final var future = new CompletableFuture<OptionalLong>();
        try {
            readFirstEntryTimestampFrom(ml, ml.getNextValidPosition(position), lostDataListener, future);
        } catch (Throwable t) {
            future.completeExceptionally(t);
        }
        return future;
    }

    private static void readFirstEntryTimestampFrom(ManagedLedger ml, Position position,
                                                    Consumer<Position> lostDataListener,
                                                    CompletableFuture<OptionalLong> future) {
        if (position.compareTo(ml.getLastConfirmedEntry()) > 0) {
            future.complete(OptionalLong.empty());
            return;
        }
        ml.asyncReadEntry(position, new AsyncCallbacks.ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    future.complete(OptionalLong.of(entry.getEntryTimestamp()));
                } catch (Throwable t) {
                    future.completeExceptionally(t);
                } finally {
                    entry.release();
                }
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                try {
                    if (!(exception instanceof NonRecoverableLedgerException)
                            || !ml.getConfig().isAutoSkipNonRecoverableData()) {
                        future.completeExceptionally(exception);
                        return;
                    }
                    log.debug().attr("managedLedger", ml.getName()).attr("position", position)
                            .exceptionMessage(exception)
                            .log("Entry is lost, reading the timestamp of the next one");
                    Position lastLostPosition = getLastLostPosition(ml, position, exception);
                    lostDataListener.accept(lastLostPosition);
                    readFirstEntryTimestampFrom(ml, ml.getNextValidPosition(lastLostPosition), lostDataListener,
                            future);
                } catch (Throwable t) {
                    future.completeExceptionally(t);
                }
            }

            @Override
            public String toString() {
                return String.format("ML [%s] read timestamp of the first entry from %s", ml.getName(), position);
            }
        }, null);
    }

    /**
     * Returns the position up to which the data is lost: the lost entry, or the end of its ledger if that is lost.
     */
    private static Position getLastLostPosition(ManagedLedger ml, Position lostPosition,
                                                ManagedLedgerException exception) {
        if (!(exception instanceof LedgerNotExistException)) {
            return lostPosition;
        }
        // Read before the ledgers: without a later ledger, it's in the lost one
        Position lastConfirmedEntry = ml.getLastConfirmedEntry();
        Long nextLedgerId = ml.getLedgersInfo().higherKey(lostPosition.getLedgerId());
        return nextLedgerId == null ? lastConfirmedEntry : PositionFactory.create(nextLedgerId, -1);
    }
}
