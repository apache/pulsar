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

import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.common.classification.InterfaceStability;

@InterfaceStability.Evolving
public class ManagedLedgerImplUtils {

    /**
     * Reverse find last valid position one-entry by one-entry.
     */
    public static CompletableFuture<Position> asyncGetLastValidPosition(final ManagedLedgerImpl ledger,
                                                                        final Predicate<Entry> predicate,
                                                                        final Position startPosition) {
        CompletableFuture<Position> future = new CompletableFuture<>();
        new ReverseFindPosition(ledger, predicate, future).resume(startPosition);
        return future;
    }

    /**
     * Trampoline for the reverse search: an entry cache hit completes the read callback inline, so recursing from
     * the callback would grow the stack once per skipped entry.
     */
    private static final class ReverseFindPosition {
        private final ManagedLedgerImpl ledger;
        private final Predicate<Entry> predicate;
        private final CompletableFuture<Position> future;
        private Position nextPosition;
        private boolean driving;
        private boolean completed;

        private ReverseFindPosition(ManagedLedgerImpl ledger, Predicate<Entry> predicate,
                                    CompletableFuture<Position> future) {
            this.ledger = ledger;
            this.predicate = predicate;
            this.future = future;
        }

        private void resume(Position position) {
            synchronized (this) {
                if (completed) {
                    return;
                }
                nextPosition = position;
                if (driving) {
                    return;
                }
                driving = true;
            }
            while (true) {
                final Position currentPosition;
                synchronized (this) {
                    if (completed || nextPosition == null) {
                        driving = false;
                        return;
                    }
                    currentPosition = nextPosition;
                    nextPosition = null;
                }
                if (!ledger.isValidPosition(currentPosition)) {
                    complete(currentPosition);
                    return;
                }
                try {
                    ledger.asyncReadEntry(currentPosition, new AsyncCallbacks.ReadEntryCallback() {
                        @Override
                        public void readEntryComplete(Entry entry, Object ctx) {
                            Position previousPosition;
                            try {
                                if (predicate.test(entry)) {
                                    complete(entry.getPosition());
                                    return;
                                }
                                previousPosition = ledger.getPreviousPosition(entry.getPosition());
                            } catch (Exception e) {
                                fail(e);
                                return;
                            } finally {
                                entry.release();
                            }
                            resume(previousPosition);
                        }

                        @Override
                        public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                            fail(exception);
                        }
                    }, null);
                } catch (Throwable t) {
                    fail(t);
                    return;
                }
            }
        }

        private void complete(Position position) {
            if (markCompleted()) {
                future.complete(position);
            }
        }

        private void fail(Throwable throwable) {
            if (markCompleted()) {
                future.completeExceptionally(throwable);
            }
        }

        private synchronized boolean markCompleted() {
            if (completed) {
                return false;
            }
            completed = true;
            nextPosition = null;
            driving = false;
            return true;
        }
    }
}
