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

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;

/**
 * Carries a cursor generation across asynchronous broker work without allocating a wrapper per read.
 * A native read must be admitted under the captured generation as well as checked at dispatch: a seek
 * between capture and admission must not let an old request consume entries from the new position.
 * Other ManagedCursor implementations retain their original read paths.
 */
public final class CursorReadGuard {
    private CursorReadGuard() {
    }

    public static Object capture(ManagedCursor cursor) {
        return cursor instanceof ManagedCursorImpl impl ? impl.getReadGeneration() : null;
    }

    public static boolean isCurrent(ManagedCursor cursor, Object generation) {
        return generation == null || generation == capture(cursor);
    }

    public static CompletableFuture<List<Entry>> readEntries(ManagedCursor cursor, Object generation,
                                                               int count, long bytes, Position max, boolean wait) {
        if (generation != null) {
            return ((ManagedCursorImpl) cursor).readEntriesIfCurrent(generation, count, bytes, max, wait);
        }
        return wait ? ManagedLedgerUtils.readEntriesWithSkipOrWait(cursor, count, bytes, max, null)
                : ManagedLedgerUtils.readEntries(cursor, count, bytes, max);
    }

    static void readOrWait(ManagedCursor cursor, Object generation, int count, long bytes,
                           ReadEntriesCallback callback, Object ctx, Position max) {
        if (generation != null) {
            ((ManagedCursorImpl) cursor).asyncReadEntriesIfCurrent(generation, count, bytes, callback, ctx, max, null);
        } else {
            cursor.asyncReadEntriesOrWait(count, bytes, callback, ctx, max);
        }
    }

    static void readWithSkipOrWait(ManagedCursor cursor, Object generation, int count, long bytes,
                                   ReadEntriesCallback callback, Object ctx, Position max, Predicate<Position> skip) {
        if (generation != null) {
            ((ManagedCursorImpl) cursor).asyncReadEntriesIfCurrent(generation, count, bytes, callback, ctx, max, skip);
        } else {
            cursor.asyncReadEntriesWithSkipOrWait(count, bytes, callback, ctx, max, skip);
        }
    }

    static Set<? extends Position> replay(ManagedCursor cursor, Object generation, Set<? extends Position> positions,
                                          ReadEntriesCallback callback, Object ctx, boolean sort) {
        if (generation != null) {
            return ((ManagedCursorImpl) cursor).asyncReplayEntriesIfCurrent(generation, positions, callback, ctx, sort);
        }
        return sort ? cursor.asyncReplayEntries(positions, callback, ctx, true)
                : cursor.asyncReplayEntries(positions, callback, ctx);
    }

    public static boolean advanceCompactedRead(ManagedCursor cursor, Object generation, Position expected,
                                                Position next, boolean force, int entries, long bytes) {
        if (generation != null) {
            return ((ManagedCursorImpl) cursor).tryAdvanceCompactedRead(generation, expected, next, force,
                    entries, bytes);
        }
        if (entries > 0) {
            cursor.updateReadStats(entries, bytes);
        }
        if (force) {
            cursor.seek(next, true);
        } else {
            cursor.seek(next);
        }
        return true;
    }
}
