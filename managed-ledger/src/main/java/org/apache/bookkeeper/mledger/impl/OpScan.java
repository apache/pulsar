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
package org.apache.bookkeeper.mledger.impl;

import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ScanCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.ScanOutcome;

@CustomLog
class OpScan implements ReadEntriesCallback {
    private final ManagedCursorImpl cursor;
    private final ManagedLedgerImpl ledger;
    private final ManagedCursorImpl.ReadGeneration generation;
    private final ScanCallback callback;
    private final Predicate<Entry> condition;
    private final Object ctx;
    private final AtomicLong remainingEntries = new AtomicLong();
    private final long timeOutMs;
    private final long startTime = System.currentTimeMillis();
    private final int batchSize;

    private OpReadEntry currentRead;
    Position searchPosition;
    Position lastSeenPosition = null;

    public OpScan(ManagedCursorImpl cursor, ManagedCursorImpl.ReadGeneration generation, int batchSize,
                  Position startPosition, Predicate<Entry> condition,
                  ScanCallback callback, Object ctx, long maxEntries, long timeOutMs) {
        this.generation = generation;
        this.batchSize = batchSize;
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize " + batchSize);
        }
        this.cursor = Objects.requireNonNull(cursor);
        this.ledger = cursor.ledger;
        this.callback = callback;
        this.condition = condition;
        this.ctx = ctx;
        this.searchPosition = startPosition;
        this.remainingEntries.set(maxEntries);
        this.timeOutMs = timeOutMs;
    }

    @Override
    public void readEntriesComplete(List<Entry> entries, Object ctx) {
        try {
            if (!cursor.isCurrentRead(generation)) {
                callback.scanComplete(lastSeenPosition, ScanOutcome.ABORTED, this.ctx);
                return;
            }
            for (Entry entry : entries) {
                if (!cursor.isCurrentRead(generation) || remainingEntries.getAndDecrement() <= 0) {
                    callback.scanComplete(lastSeenPosition, ScanOutcome.ABORTED, this.ctx);
                    return;
                }
                lastSeenPosition = entry.getPosition();
                boolean proceed = condition.test(entry);
                if (!cursor.isCurrentRead(generation) || !proceed) {
                    callback.scanComplete(lastSeenPosition,
                            cursor.isCurrentRead(generation) ? ScanOutcome.USER_INTERRUPTED : ScanOutcome.ABORTED,
                            this.ctx);
                    return;
                }
            }
            // The operation owns its continuation even for an entirely filtered ledger.
            Position next = currentRead.getNextReadPosition();
            // A full final batch can exhaust the budget exactly at the tail. Conversely, a read that
            // exhausted its retries without advancing can still have confirmed entries left to scan.
            if (next.compareTo(searchPosition) <= 0 || remainingEntries.get() == 0) {
                ScanOutcome outcome = cursor.hasMoreEntries(next) ? ScanOutcome.ABORTED : ScanOutcome.COMPLETED;
                callback.scanComplete(lastSeenPosition, outcome, this.ctx);
                return;
            }
            searchPosition = next;
        } catch (Throwable t) {
            log.error().exception(t).log("Unhandled error");
            callback.scanFailed(ManagedLedgerException.getManagedLedgerException(t),
                    Optional.ofNullable(lastSeenPosition), OpScan.this.ctx);
            return;
        } finally {
            // Scanning does not advance the reader. Its next read still needs these cached entries.
            EntryImpl.releaseDiscarded(entries);
        }
        find();
    }

    @Override
    public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
        callback.scanFailed(exception, Optional.ofNullable(searchPosition), OpScan.this.ctx);
    }

    public void find() {
        if (!cursor.isCurrentRead(generation) || remainingEntries.get() <= 0) {
            callback.scanComplete(lastSeenPosition, ScanOutcome.ABORTED, OpScan.this.ctx);
            return;
        }
        if (System.currentTimeMillis() - startTime > timeOutMs) {
            log.info().attr("cursor", OpScan.this.cursor).log("Scan abort after hitting the deadline");
            callback.scanComplete(lastSeenPosition, ScanOutcome.ABORTED, OpScan.this.ctx);
            return;
        }
        try {
            if (!cursor.hasMoreEntries(searchPosition)) {
                callback.scanComplete(lastSeenPosition, ScanOutcome.COMPLETED, OpScan.this.ctx);
                return;
            }
            currentRead = OpReadEntry.create(cursor, searchPosition, batchSize, NO_MAX_SIZE_LIMIT,
                    this, OpScan.this.ctx, null, null, false);
            currentRead.generation = generation;
        } catch (Throwable error) {
            // Preparing a later batch runs inside the previous read's completion callback.
            readEntriesFailed(ManagedLedgerException.getManagedLedgerException(error), ctx);
            return;
        }
        cursor.readOperationStarted();
        ledger.asyncReadEntries(currentRead);
    }
}
