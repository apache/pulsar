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

import com.google.common.base.MoreObjects;
import com.google.common.collect.Range;
import java.lang.ref.WeakReference;
import java.util.Map;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.api.proto.CommandSubscribe;

public class NonDurableCursorImpl extends ManagedCursorImpl {

    private final boolean readCompacted;
    // A seek recreates the subscription but reuses this cursor when the reader reconnects.
    private volatile boolean resetByTimestamp;
    private volatile Pair<WeakReference<Object>, Long> resetReader;

    public boolean wasResetFor(Object connection, long consumerId) {
        var reader = resetReader;
        return reader != null && reader.getLeft().refersTo(connection) && reader.getRight() == consumerId;
    }

    public boolean isResetByTimestamp() {
        return resetByTimestamp;
    }

    public void recordReset(boolean resetByTimestamp, Object connection, long consumerId) {
        this.resetByTimestamp = resetByTimestamp;
        // Consumer IDs are connection-local. A cached cursor must not keep the connection alive.
        resetReader = connection == null ? null : Pair.of(new WeakReference<>(connection), consumerId);
    }

    NonDurableCursorImpl(BookKeeper bookkeeper, ManagedLedgerImpl ledger, String cursorName,
                         Position startCursorPosition, CommandSubscribe.InitialPosition initialPosition,
                         boolean isReadCompacted) {
        super(bookkeeper, ledger, cursorName);
        this.readCompacted = isReadCompacted;

        // Compare with "latest" position marker by using only the ledger id. Since the C++ client is using 48bits to
        // store the entryId, it's not able to pass a Long.max() as entryId. In this case there's no point to require
        // both ledgerId and entryId to be Long.max()
        Pair<Position, Long> lastPositionCounter = ledger.getLastPositionAndCounter();
        if (startCursorPosition == null || startCursorPosition.compareTo(lastPositionCounter.getLeft()) > 0) {
            // Start from last entry
            switch (initialPosition) {
                case Latest:
                    initializeCursorPosition(lastPositionCounter);
                    break;
                case Earliest:
                    if (isReadCompacted) {
                        recoverCursor(ledger.getPreviousPosition(ledger.getFirstPosition()));
                        lastMarkDeleteEntry = new MarkDeleteEntry(markDeletePosition, getProperties(), null, null);
                    } else {
                        initializeCursorPosition(ledger.getFirstPositionAndCounter());
                    }
                    break;
            }
        } else if (startCursorPosition.getLedgerId() == PositionFactory.EARLIEST.getLedgerId()) {
            // Start from invalid ledger to read from first available entry
            recoverCursor(ledger.getPreviousPosition(ledger.getFirstPosition()));
        } else {
            // Since the cursor is positioning on the mark-delete position, we need to take 1 step back from the desired
            // read-position
            recoverCursor(startCursorPosition);
        }
        STATE_UPDATER.set(this, State.Open);
        log.info()
                .attr("readPosition", readPosition)
                .attr("markDeletePosition", markDeletePosition)
                .log("Created non-durable cursor");
    }

    private void recoverCursor(Position mdPosition) {
        Pair<Position, Long> lastEntryAndCounter = ledger.getLastPositionAndCounter();
        this.readPosition = isReadCompacted() ? mdPosition.getNext() : ledger.getNextValidPosition(mdPosition);
        ledger.onCursorReadPositionUpdated(this, readPosition);
        markDeletePosition = ledger.getPreviousPosition(this.readPosition);

        // Initialize the counter such that the difference between the messages written on the ML and the
        // messagesConsumed is equal to the current backlog (negated).
        if (null != this.readPosition) {
            long initialBacklog = readPosition.compareTo(lastEntryAndCounter.getLeft()) <= 0
                ? ledger.getNumberOfEntries(Range.closed(readPosition, lastEntryAndCounter.getLeft())) : 0;
            messagesConsumedCounter = lastEntryAndCounter.getRight() - initialBacklog;
        } else {
            log.warn()
                    .attr("mdPosition", mdPosition)
                    .attr("readPosition", readPosition)
                    .log("Recovered a non-durable cursor but didn't find a valid read position");
        }
    }

    @Override
    public boolean isDurable() {
        return false;
    }

    /// Overridden methods from ManagedCursorImpl. Void implementation to skip cursor persistence

    @Override
    void recover(final VoidCallback callback) {
        /// No-Op
    }

    @Override
    protected void internalAsyncMarkDelete(final Position newPosition, Map<String, Long> properties,
            final MarkDeleteCallback callback, final Object ctx, Runnable alignAcknowledgeStatusAfterPersisted) {
        // Bypass persistence of mark-delete position and individually deleted messages info
        MarkDeleteEntry mdEntry;
        lock.writeLock().lock();
        try {
            // use given properties or when missing, use the properties from the previous field value
            Map<String, Long> propertiesToUse = properties != null ? properties : getProperties();
            mdEntry = new MarkDeleteEntry(newPosition, propertiesToUse, callback, ctx,
                    alignAcknowledgeStatusAfterPersisted);
            lastMarkDeleteEntry = mdEntry;
            mdEntry.alignAcknowledgeStatus();
        } finally {
            lock.writeLock().unlock();
        }
        // it is important to advance cursor so the retention can kick in as expected.
        ledger.onCursorMarkDeletePositionUpdated(NonDurableCursorImpl.this, mdEntry.newPosition);

        callback.markDeleteComplete(ctx);
    }

    @Override
    public void asyncClose(CloseCallback callback, Object ctx) {
        STATE_UPDATER.set(this, State.Closed);
        closeWaitingCursor();
        setInactive();
        callback.closeComplete(ctx);
    }

    public void asyncDeleteCursor(final String consumerName, final DeleteCursorCallback callback, final Object ctx) {
        /// No-Op
        callback.deleteCursorComplete(ctx);
    }

    public boolean isReadCompacted() {
        return readCompacted;
    }

    @Override
    public void rewind() {
        // For reading the compacted data,
        // we couldn't reset the read position to the next valid position of the original topic.
        // Otherwise, the remaining data in the compacted ledger will be skipped.
        if (!readCompacted) {
            super.rewind();
        } else {
            readPosition = markDeletePosition.getNext();
            ledger.onCursorReadPositionUpdated(this, readPosition);
        }
    }

    @Override
    public synchronized String toString() {
        return MoreObjects.toStringHelper(this)
                .add("ledger", ledger.getName())
                .add("cursor", getName())
                .add("ackPos", markDeletePosition)
                .add("readPos", readPosition)
                .toString();
    }

}
