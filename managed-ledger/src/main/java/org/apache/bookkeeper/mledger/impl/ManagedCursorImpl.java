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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static org.apache.bookkeeper.mledger.ManagedLedgerException.getManagedLedgerException;
import static org.apache.bookkeeper.mledger.impl.EntryCountEstimator.estimateEntryCountByBytesSize;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.DEFAULT_LEDGER_DELETE_RETRIES;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.createManagedLedgerException;
import static org.apache.bookkeeper.mledger.util.Errors.isNoSuchLedgerExistsException;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import com.google.common.util.concurrent.RateLimiter;
import io.github.merlimat.slog.Logger;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.LongUnaryOperator;
import java.util.function.Predicate;
import java.util.stream.LongStream;
import lombok.Getter;
import org.apache.bookkeeper.client.AsyncCallback.CloseCallback;
import org.apache.bookkeeper.client.AsyncCallback.OpenCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.api.BKException.Code;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ClearBacklogCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.FindEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ScanCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.SkipEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.EntryReadCountHandler;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursorAttributes;
import org.apache.bookkeeper.mledger.ManagedCursorMXBean;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.BatchedEntryDeletionIndexInfo;
import org.apache.bookkeeper.mledger.proto.LongListMap;
import org.apache.bookkeeper.mledger.proto.LongProperty;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.MessageRange;
import org.apache.bookkeeper.mledger.proto.NestedPositionInfo;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.mledger.proto.StringProperty;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.LongPairRangeSet;
import org.apache.pulsar.common.util.collections.LongPairRangeSet.LongPairConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.jspecify.annotations.Nullable;

@SuppressWarnings("checkstyle:javadoctype")
public class ManagedCursorImpl implements ManagedCursor {
    static final Comparator<Entry> ENTRY_COMPARATOR = (e1, e2) -> {
        if (e1.getLedgerId() != e2.getLedgerId()) {
            return e1.getLedgerId() < e2.getLedgerId() ? -1 : 1;
        }

        if (e1.getEntryId() != e2.getEntryId()) {
            return e1.getEntryId() < e2.getEntryId() ? -1 : 1;
        }

        return 0;
    };
    private static final Logger slog = Logger.get(ManagedCursorImpl.class);

    protected final BookKeeper bookkeeper;
    protected final ManagedLedgerImpl ledger;
    private final String name;
    protected final Logger log;

    private volatile Map<String, String> cursorProperties;
    private final BookKeeper.DigestType digestType;

    protected volatile Position markDeletePosition;

    // this position is have persistent mark delete position
    protected volatile Position persistentMarkDeletePosition;
    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, Position>
            INPROGRESS_MARKDELETE_PERSIST_POSITION_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, Position.class,
                    "inProgressMarkDeletePersistPosition");
    protected volatile Position inProgressMarkDeletePersistPosition;
    // Guarded by pendingMarkDeleteOps. Two different writes can use the same Position instance.
    private MarkDeleteEntry inProgressMarkDelete;

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, Position> READ_POSITION_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, Position.class, "readPosition");
    protected volatile Position readPosition;

    // A generation lasts until an explicit reposition or close, including a seek to the same coordinates.
    // Publish it AFTER the new position under the cursor write lock. Readers sample it first and validate
    // it again under that same lock at every position commit. No per-read allocation is needed.
    static final class ReadGeneration {
        // A storage read can advance across several ledgers before it hands a batch to its caller.
        // The slot is idle (null), reserved, or holds the position before its first undelivered entry.
        private static final Object RESERVED = new Object();
        private static final Object DELETING = new Object();
        private final AtomicReference<Object> slot = new AtomicReference<>();

        boolean acquire() {
            return slot.compareAndSet(null, RESERVED);
        }

        boolean release() {
            return slot.getAndSet(null) != DELETING;
        }

        // Called under the cursor write lock. Either completion releases the slot first and delivers
        // the batch, or deletion claims the position and completion discards the batch.
        Position beginDeletion() {
            Object pending = slot.getAndSet(DELETING);
            return pending instanceof Position position ? position : null;
        }
    }

    volatile ReadGeneration readGeneration = new ReadGeneration();
    private final Predicate<Position> skipDeleted = this::isMessageDeleted;
    // ACKs do not invalidate an entire batch. Recheck accumulated entries if an ACK raced with delivery.
    volatile long ackVersion;

    /** Opaque identity for a broker read spanning more than one asynchronous step. */
    public Object getReadGeneration() {
        return readGeneration;
    }

    boolean isCurrentRead(Object generation) {
        ReadGeneration current = readGeneration;
        return generation == current && !isClosed();
    }

    // keeps sample of last read-position for validation and monitoring if read-position is not moving forward.
    protected volatile Position statsLastReadPosition;

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, MarkDeleteEntry>
            LAST_MARK_DELETE_ENTRY_UPDATER = AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class,
            MarkDeleteEntry.class, "lastMarkDeleteEntry");
    protected volatile MarkDeleteEntry lastMarkDeleteEntry;

    /**
     * One registration of a read in {@link #waitingReadOp}. Every registration gets a new instance that is never
     * reused, so a compare-and-set on it claims exactly that registration, even after its pooled
     * {@link OpReadEntry} has been recycled and registered again by a later read.
     */
    static final class WaitingRead {
        final OpReadEntry op;
        final int opReadId;

        WaitingRead(OpReadEntry op) {
            this.op = op;
            this.opReadId = op.id;
        }
    }

    static final WaitingRead WAITING_READ_FOR_CLOSED_CURSOR =
            new WaitingRead(OpReadEntry.WAITING_READ_OP_FOR_CLOSED_CURSOR);

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, WaitingRead> WAITING_READ_OP_UPDATER =
        AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, WaitingRead.class, "waitingReadOp");
    @SuppressWarnings("unused")
    private volatile WaitingRead waitingReadOp = null;

    public static final int FALSE = 0;
    public static final int TRUE = 1;
    // Set and cleared under pendingMarkDeleteOps. Volatile supports mark-delete admission.
    private volatile ResetAckStateSnapshot activeReset;
    // Replaced under the cursor write lock on a successful reset. All ACKs computed
    // against the same cursor state share one token, including while waiting for queue admission.
    private volatile AckGeneration resetGeneration = new AckGeneration();
    private static final AtomicIntegerFieldUpdater<ManagedCursorImpl> PENDING_READ_OPS_UPDATER =
        AtomicIntegerFieldUpdater.newUpdater(ManagedCursorImpl.class, "pendingReadOps");
    @SuppressWarnings("unused")
    private volatile int pendingReadOps = 0;

    private static final AtomicLongFieldUpdater<ManagedCursorImpl> MSG_CONSUMED_COUNTER_UPDATER =
            AtomicLongFieldUpdater.newUpdater(ManagedCursorImpl.class, "messagesConsumedCounter");
    // This counters are used to compute the numberOfEntries and numberOfEntriesInBacklog values, without having to look
    // at the list of ledgers in the ml. They are initialized to (-backlog) at opening, and will be incremented each
    // time a message is read or deleted.
    protected volatile long messagesConsumedCounter;

    // Current ledger used to append the mark-delete position
    @VisibleForTesting
    volatile LedgerHandle cursorLedger;

    // Guard updates to the handle and its read-only flag with the cursor monitor.
    private boolean isCursorLedgerReadOnly = true;
    // Guarded by the same monitor. DeletingFailed can mean either metadata or ledger deletion failed.
    private boolean cursorMetadataDeleted;
    private boolean ledgerForceRecovery;

    // Stat of the cursor z-node
    // NOTE: Don't update cursorLedgerStat alone,
    // please use updateCursorLedgerStat method to update cursorLedgerStat and managedCursorInfo at the same time.
    private volatile Stat cursorLedgerStat;
    private final Object cursorPropertiesLock = new Object();
    // Guarded by cursorPropertiesLock. Deletion must drain submitted writes before reusing the name.
    private int pendingMetadataWrites;
    private CompletableFuture<Void> metadataWritesDrained;
    private volatile ManagedCursorInfo managedCursorInfo;

    // Cursor ledgers whose publication in the cursor z-node may have committed, by ledger ID. Each is deleted once
    // the z-node moves past the version that its publication expected without referencing it.
    private final Map<Long, RetainedCursorLedger> retainedCursorLedgers = new ConcurrentHashMap<>();

    private record RetainedCursorLedger(LedgerHandle handle, long expectedVersion) {
    }

    private static final LongPairConsumer<Position> positionRangeConverter = PositionFactory::create;

    private static final LongPairConsumer<PositionRecyclable> recyclePositionRangeConverter = PositionRecyclable::get;
    protected final PositionRangeSet individualDeletedMessages;

    // Entries through the live mark are hidden from readers but may still be needed by an older
    // checkpoint until the cumulative ACK is durable. Only spare index capacity can hold them.
    @Getter
    @VisibleForTesting
    @Nullable protected final ConcurrentSkipListMap<Position, BitSet> batchDeletedIndexes;
    protected final ReadWriteLock lock = new ReentrantReadWriteLock();

    // Reuse the last encoded checkpoint instead of retaining each ACK consumed by a later advance.
    // It may not be durable. Only its individual ACKs and batch indexes can supplement a lower
    // checkpoint. Guarded by the cursor lock after recovery and replaced only on a successful reset.
    private PositionInfo reusablePositionInfo = new PositionInfo();

    private RateLimiter markDeleteLimiter;
    // The cursor is considered "dirty" when there are mark-delete updates that are only applied in memory,
    // because of the rate limiting, or property changes that no mark-delete has persisted yet.
    private volatile boolean isDirty = false;

    // Serializes activity transitions, including changes to the ledger's active-cursor registration.
    private final Object activityLock = new Object();

    // Guarded by activityLock.
    private boolean alwaysInactive = false;

    private static final long NO_MAX_SIZE_LIMIT = ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;

    private long entriesReadCount;
    private long entriesReadSize;
    private int individualDeletedMessagesSerializedSize;
    private static final String COMPACTION_CURSOR_NAME = "__compaction";
    private volatile boolean cacheReadEntry = false;

    // active state cache in ManagedCursor. It should be in sync with the state in activeCursors in ManagedLedger.
    private volatile boolean isActive = false;

    // Emit the truncation WARN logs exactly once per crossing.
    private final AtomicBoolean lastCursorDataFullyPersistable = new AtomicBoolean(true);
    private final AtomicBoolean lastBatchDeletedIndexFullyPersistable = new AtomicBoolean(true);

    // This is a lock used to update the registration state of the cursor in the managed ledger.
    private final Object registerToWaitingCursorsLock = new Object();
    // This is used to track if the cursor is registered in the managed ledger's waitingCursors queue
    boolean registeredToWaitingCursors = false;

    private static final class ResetAckStateSnapshot {
        final Map<Position, BitSet> batchDeletedIndexes;
        final PositionInfo positionInfo = new PositionInfo();
        // Captured at submission, when the reset temporarily replaces lastMarkDeleteEntry.
        MarkDeleteEntry previousCheckpoint;
        WaitingRead displaced;

        ResetAckStateSnapshot(Map<Position, BitSet> batchDeletedIndexes) {
            this.batchDeletedIndexes = batchDeletedIndexes;
        }
    }

    private static final class AckGeneration {
        // Most ACKs have no caller context. Share their admission token until the next successful reset.
        final AckContext noContext = new AckContext(this, null, null, null, 0);

        AckContext withContext(Object ctx, @Nullable MarkDeleteEntry inherited) {
            if (inherited == null) {
                return ctx == null ? noContext : new AckContext(this, ctx, null, null, 0);
            }
            // Keep just the source of inherited properties, never an earlier callback or its group.
            return new AckContext(this, ctx, inherited.properties, inherited.propertiesPosition,
                    inherited.propertiesOrder);
        }
    }

    private record AckContext(AckGeneration generation, Object callerContext, Map<String, Long> properties,
                              Position propertiesPosition, long propertiesOrder) {
    }

    // Rollover can move a flush from the last entry of a ledger to entry -1 of the next ledger.
    private record FlushContext(AckGeneration generation, Position originalPosition, Position propertiesPosition,
                                long propertiesOrder) {
    }

    // Guarded by pendingMarkDeleteOps. Only explicit ACKs publish a new set of properties.
    private long nextPropertiesOrder;

    // A flush may advance old:last to next:-1. Preserve this equivalence across failed resets
    // without publishing the flush's stale properties over an ACK that is still being admitted.
    private record FlushRollover(Position from, Position to) {
    }

    private volatile FlushRollover flushRollover;

    private Position positionAfterRollover(Position position) {
        FlushRollover rollover = flushRollover;
        return rollover != null && rollover.from().equals(position) && rollover.to().equals(markDeletePosition)
                ? rollover.to() : position;
    }

    class MarkDeleteEntry {
        final Position newPosition;
        final MarkDeleteCallback callback;
        final Object ctx;
        final Map<String, Long> properties;
        // An implicit ACK can move the checkpoint without supplying newer properties.
        private final Position propertiesPosition;
        private final long propertiesOrder;
        final Runnable alignAcknowledgeStatusAfterPersisted;
        // Only a cursor reset supplies its own alignAcknowledgeStatusAfterPersisted, which replaces the whole
        // acknowledgment state, so it must be persisted and applied even when other entries are queued behind it.
        final boolean resetsCursor;

        // One write can represent a group of queued requests. Notify every caller of that write's outcome.
        List<MarkDeleteEntry> callbackGroup;

        public MarkDeleteEntry(Position newPosition, Map<String, Long> properties,
                MarkDeleteCallback callback, Object ctx) {
            this(newPosition, properties, callback, ctx, null);
        }

        public MarkDeleteEntry(Position newPosition, Map<String, Long> properties,
                MarkDeleteCallback callback, Object ctx, Runnable alignAcknowledgeStatusAfterPersisted) {
            this(newPosition, properties, newPosition, 0, callback, ctx, alignAcknowledgeStatusAfterPersisted);
        }

        private MarkDeleteEntry(Position newPosition, Map<String, Long> properties, Position propertiesPosition,
                long propertiesOrder, MarkDeleteCallback callback, Object ctx,
                Runnable alignAcknowledgeStatusAfterPersisted) {
            this.resetsCursor = alignAcknowledgeStatusAfterPersisted != null;
            if (alignAcknowledgeStatusAfterPersisted == null) {
                alignAcknowledgeStatusAfterPersisted = () -> recordPersistedPosition(newPosition);
            }
            this.newPosition = newPosition;
            this.properties = properties;
            this.propertiesPosition = propertiesPosition;
            this.propertiesOrder = propertiesOrder;
            this.callback = callback;
            this.ctx = ctx;
            this.alignAcknowledgeStatusAfterPersisted = alignAcknowledgeStatusAfterPersisted;
        }

        MarkDeleteEntry withProperties(Map<String, Long> newProperties) {
            return copy(newPosition, newProperties, this);
        }

        Position positionForPersistence() {
            return resetsCursor ? newPosition : positionAfterRollover(newPosition);
        }

        MarkDeleteEntry forPersistence() {
            Position position = positionForPersistence();
            return position == newPosition ? this : copy(position, properties, this);
        }

        // A checkpoint can inherit a newer explicit ACK without moving to that ACK's position.
        // Break ties by publication order, including when both entries inherited from the same position.
        MarkDeleteEntry withLatestProperties(@Nullable MarkDeleteEntry other) {
            return withLatestProperties(other, positionForPersistence());
        }

        private MarkDeleteEntry withLatestProperties(@Nullable MarkDeleteEntry other, Position limit) {
            if (other == null || other == this || resetsCursor || other.resetsCursor) {
                return this;
            }
            Position source = positionAfterRollover(other.propertiesPosition);
            if (source.compareTo(limit) > 0) {
                return this;
            }
            int order = source.compareTo(positionAfterRollover(propertiesPosition));
            if (order < 0 || (order == 0 && (other.propertiesOrder < propertiesOrder
                    || (other.propertiesOrder == propertiesOrder && other.properties == properties)))) {
                return this;
            }
            return copy(newPosition, other.properties, other);
        }

        private MarkDeleteEntry copy(Position position, Map<String, Long> newProperties, MarkDeleteEntry source) {
            return new MarkDeleteEntry(position, newProperties, source.propertiesPosition,
                    source.propertiesOrder, callback, ctx, null);
        }

        // Called under pendingMarkDeleteOps, before this write is detached for notification.
        void joinCallbacks(MarkDeleteEntry covered) {
            if (callbackGroup == null) {
                callbackGroup = new ArrayList<>();
                callbackGroup.add(this);
            }
            if (covered.callbackGroup == null) {
                callbackGroup.add(covered);
            } else {
                callbackGroup.addAll(covered.callbackGroup);
                covered.callbackGroup = null;
            }
        }

        public void triggerComplete() {
            notifyCallbacks(null);
        }

        public void alignAcknowledgeStatus() {
            this.alignAcknowledgeStatusAfterPersisted.run();
        }

        public void triggerFailed(ManagedLedgerException exception) {
            notifyCallbacks(exception);
        }

        private void notifyCallbacks(@Nullable ManagedLedgerException failure) {
            if (callbackGroup == null) {
                notifyCallback(failure);
            } else {
                // The checkpoint may outlive all the callers whose writes it represents.
                List<MarkDeleteEntry> group = callbackGroup;
                callbackGroup = null;
                notifyMarkDeleteCallbacks(group, failure);
            }
        }

        private void notifyCallback(@Nullable ManagedLedgerException failure) {
            if (callback == null) {
                return;
            }
            Object callerContext = ctx instanceof AckContext ack ? ack.callerContext() : ctx;
            try {
                if (failure == null) {
                    callback.markDeleteComplete(callerContext);
                } else {
                    callback.markDeleteFailed(failure, callerContext);
                }
            } catch (VirtualMachineError fatal) {
                throw fatal;
            } catch (Throwable t) {
                // A callback must not skip the rest of a batch or turn a successful metadata write into a
                // second completion that decrements the pending write count again.
                log.warn().attr("position", newPosition).exception(t).log("Mark delete callback failed");
            }
        }
    }

    protected final ArrayDeque<MarkDeleteEntry> pendingMarkDeleteOps = new ArrayDeque<>();
    // Guarded by pendingMarkDeleteOps. A close that overlaps a cursor-ledger switch waits for the new ledger and
    // for the mark-deletes queued behind the switch before it persists the final cursor position.
    private CompletableFuture<Void> ledgerSwitchFuture = CompletableFuture.completedFuture(null);
    // Guarded by pendingMarkDeleteOps. A direct reset can be outstanding without a ledger switch.
    private CompletableFuture<Void> resetWriteFuture = CompletableFuture.completedFuture(null);
    // Published together with Closing under pendingMarkDeleteOps, so overlapping closes share the write result.
    private Futures.CloseFuture closeResult;
    private enum LedgerSwitchPhase {
        WAITING_FOR_PENDING_WRITES,
        CREATING_LEDGER,
        DRAINING_QUEUED_WRITES
    }
    // Guarded by pendingMarkDeleteOps and only meaningful while ledgerSwitchFuture is incomplete.
    private LedgerSwitchPhase ledgerSwitchPhase = LedgerSwitchPhase.DRAINING_QUEUED_WRITES;
    // Guarded by pendingMarkDeleteOps. Set by a close that overlaps position writes that fell back to the cursor
    // z-node, and completed once the submitted mark-deletes have finished.
    private CompletableFuture<Void> submittedMarkDeletesFinished;
    private static final AtomicIntegerFieldUpdater<ManagedCursorImpl> PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER =
        AtomicIntegerFieldUpdater.newUpdater(ManagedCursorImpl.class, "pendingMarkDeletedSubmittedCount");
    @SuppressWarnings("unused")
    private volatile int pendingMarkDeletedSubmittedCount = 0;
    private volatile long lastLedgerSwitchTimestamp;
    // Stable per-cursor jitter so cursors created together don't roll over their ledgers together. It is
    // drawn once, so it doesn't change on each check, and applied to the live config, so config updates
    // are not missed. The time jitter is in [1.0, 1.05), like the managed ledger's. The entries jitter is
    // in (0.95, 1.0], so the configured max entries per ledger is never exceeded.
    private final double rolloverTimeJitter;
    private final double rolloverEntriesJitter;
    private final Clock clock;

    private static final AtomicLongFieldUpdater<ManagedCursorImpl> LAST_ACTIVE_UPDATER =
            AtomicLongFieldUpdater.newUpdater(ManagedCursorImpl.class, "lastActive");
    // The last active time (Unix time, milliseconds) of the cursor, negated while the cursor is idle (see markIdle())
    private volatile long lastActive;
    @Getter
    private volatile long lastMarkDeleteAdvancedAt;
    // Whether the cursor was idle when it was last persisted: once it is used again, it has to be persisted again, or
    // it would be recovered as idle since before it was used
    private volatile boolean idlePersisted;

    public enum State {
        Uninitialized(false), // Cursor is being initialized
        NoLedger(false), // There is no metadata ledger open for writing
        Open(false), // Metadata ledger is ready
        SwitchingLedger(false), // The metadata ledger is being switched
        Closing(true), // The managed cursor is closing
        Closed(true), // The managed cursor has been closed
        Deleting(true), // The managed cursor is being deleted
        Deleted(true), // The managed cursor has been deleted
        DeletingFailed(true); // The managed cursor deletion failed, state allows retrying deletion.

        // Indicate if the cursor is in a state that is considered closed
        private final boolean closedState;

        State(boolean closedState) {
            this.closedState = closedState;
        }

        /**
         * Returns true if the state is considered closed.
         */
        public boolean isClosed() {
            return closedState;
        }

        public boolean isDeletingOrDeleted() {
            return this == Deleting || this == Deleted;
        }
    }

    protected static final AtomicReferenceFieldUpdater<ManagedCursorImpl, State> STATE_UPDATER =
        AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, State.class, "state");
    protected volatile State state = State.Uninitialized;
    // Whether initialize found an existing cursor in the metadata store and recovered it instead of creating a new one.
    private volatile boolean recoveredFromExistingCursor;

    protected final ManagedCursorMXBean mbean;

    private volatile ManagedCursorAttributes managedCursorAttributes;
    private static final AtomicReferenceFieldUpdater<ManagedCursorImpl, ManagedCursorAttributes> ATTRIBUTES_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(ManagedCursorImpl.class, ManagedCursorAttributes.class,
                    "managedCursorAttributes");

    @SuppressWarnings("checkstyle:javadoctype")
    public interface VoidCallback {
        void operationComplete();

        void operationFailed(ManagedLedgerException exception);
    }

    @VisibleForTesting
    protected ManagedCursorImpl(BookKeeper bookkeeper, ManagedLedgerImpl ledger, String cursorName) {
        this.bookkeeper = bookkeeper;
        this.cursorProperties = Collections.emptyMap();
        this.ledger = ledger;
        this.name = cursorName;
        this.log = slog.with().ctx(ledger.getLogger()).attr("cursor", name).build();
        this.individualDeletedMessages = new PositionRangeSet(positionRangeConverter,
                getConfig().isPersistentUnackedRangesWithMultipleEntriesEnabled());
        if (getConfig().isDeletionAtBatchIndexLevelEnabled()) {
            this.batchDeletedIndexes = new ConcurrentSkipListMap<>();
        } else {
            this.batchDeletedIndexes = null;
        }
        this.digestType = BookKeeper.DigestType.fromApiDigestType(getConfig().getDigestType());
        PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER.set(this, 0);
        PENDING_READ_OPS_UPDATER.set(this, 0);
        WAITING_READ_OP_UPDATER.set(this, null);
        this.clock = getConfig().getClock();
        this.lastActive = this.clock.millis();
        this.lastLedgerSwitchTimestamp = this.clock.millis();
        this.rolloverTimeJitter = 1 + ThreadLocalRandom.current().nextDouble() * 0.05;
        this.rolloverEntriesJitter = 1 - ThreadLocalRandom.current().nextDouble() * 0.05;

        if (getConfig().getThrottleMarkDelete() > 0.0) {
            markDeleteLimiter = RateLimiter.create(getConfig().getThrottleMarkDelete());
        } else {
            // Disable mark-delete rate limiter
            markDeleteLimiter = null;
        }
        this.mbean = new ManagedCursorMXBeanImpl(this);
        this.ledgerForceRecovery = getConfig().isLedgerForceRecovery();
    }

    /**
     * Adopts the stored record as the cached one unless a concurrent write or refresh has already
     * moved the cache past its version. The version check and the publication run in one critical
     * section: with them split, a conflict refresh waiting on its asynchronous ownership check
     * could complete on another thread in between and install a newer snapshot that this update
     * would then roll back. A refresh that began from {@code expectedStat} may adopt a record from
     * a different node, as happens when a metadata store migration changes the creation timestamp.
     * Once the cache has moved past {@code expectedStat}, a record from a different node no longer
     * overrides it: the stores' wall clocks cannot order the two nodes.
     *
     * @return whether the record was adopted; retained-ledger cleanup and the completion of the
     *         caller's future stay with the caller, outside the lock
     */
    private boolean adoptCursorInfoIfNotOlder(ManagedCursorInfo cursorInfo, Stat stat, Stat expectedStat) {
        // The three fields describe one persisted cursor state: the properties are rebuilt from
        // the info so a version refresh cannot pair a fresh stat with stale properties. The stat
        // is written last: a lock-free reader that observes the new stat then also observes the
        // new properties, as the pre-existing volatile ordering guaranteed.
        Map<String, String> rebuiltProperties = new HashMap<>();
        for (int i = 0; i < cursorInfo.getCursorPropertiesCount(); i++) {
            StringProperty property = cursorInfo.getCursorPropertyAt(i);
            rebuiltProperties.put(property.getName(), property.getValue());
        }
        synchronized (cursorPropertiesLock) {
            Stat localStat = this.cursorLedgerStat;
            boolean notOlder;
            if (localStat == null || isSameRecord(localStat, expectedStat)) {
                // No concurrent write or refresh moved the cache while this operation was in flight.
                // The different creation timestamp may be from a metadata store migration.
                notOlder = true;
            } else if (localStat.getCreationTimestamp() == stat.getCreationTimestamp()) {
                // Same node: the version must not go back.
                notOlder = localStat.getVersion() <= stat.getVersion();
            } else {
                // The cache has moved and the record is from a different node. A metadata-store
                // wall clock cannot order the two nodes — during an online migration the target
                // store assigns a creation timestamp that can be smaller than the source's — so a
                // different creation timestamp never overrides the moved cache, the same way
                // reconcileCursorLedgerPublication treats it.
                notOlder = false;
            }
            if (notOlder) {
                this.managedCursorInfo = cursorInfo;
                this.cursorProperties = Collections.unmodifiableMap(rebuiltProperties);
                this.cursorLedgerStat = stat;
            }
            return notOlder;
        }
    }

    /**
     * A refresh that finds the record unchanged caches it with a new Stat, so compare the values and not the instances.
     */
    private static boolean isSameRecord(Stat stat, Stat other) {
        return other != null && stat.getVersion() == other.getVersion()
                && stat.getCreationTimestamp() == other.getCreationTimestamp();
    }

    /**
     * Updates the cached record unless it is already newer, see {@link #adoptCursorInfoIfNotOlder}, and then deletes
     * the retained cursor ledgers that the record proves unreferenced.
     *
     * @param expectedStat the cached stat when the write or read that returned the record started
     * @return whether the cached record was updated
     */
    private boolean updateCursorLedgerStat(ManagedCursorInfo cursorInfo, Stat stat, Stat expectedStat) {
        boolean adopted = adoptCursorInfoIfNotOlder(cursorInfo, stat, expectedStat);
        if (adopted) {
            deleteUnreferencedRetainedCursorLedgers(cursorInfo, stat);
        }
        return adopted;
    }

    private void retainCursorLedger(LedgerHandle lh, long expectedVersion) {
        synchronized (this) {
            if (!cursorMetadataDeleted) {
                // Added under the monitor, so that asyncDeleteCursorLedger deletes it.
                retainedCursorLedgers.put(lh.getId(), new RetainedCursorLedger(lh, expectedVersion));
                return;
            }
        }
        // The cursor z-node has been removed, so it cannot reference this ledger anymore.
        asyncDeleteLedger(lh);
    }

    private void deleteUnreferencedRetainedCursorLedgers(ManagedCursorInfo cursorInfo, Stat stat) {
        if (retainedCursorLedgers.isEmpty() || cursorInfo == null || stat == null) {
            return;
        }
        retainedCursorLedgers.forEach((ledgerId, retained) -> {
            // A CAS that expected an older version can no longer commit, and the z-node does not reference the ledger.
            if (retained.expectedVersion() < stat.getVersion() && ledgerId != cursorInfo.getCursorsLedgerId()
                    && retainedCursorLedgers.remove(ledgerId, retained)) {
                log.debug().attr("ledgerId", ledgerId).attr("version", stat.getVersion())
                        .log("Deleting retained cursor ledger that the cursor z-node does not reference");
                asyncDeleteLedger(retained.handle());
            }
        });
    }

    private void deleteRetainedCursorLedgers() {
        retainedCursorLedgers.forEach((ledgerId, retained) -> {
            if (retainedCursorLedgers.remove(ledgerId, retained)) {
                asyncDeleteLedger(retained.handle());
            }
        });
    }

    @Override
    public Map<String, Long> getProperties() {
        return lastMarkDeleteEntry != null ? lastMarkDeleteEntry.properties : Collections.emptyMap();
    }

    @Override
    public boolean isCursorDataFullyPersistable() {
        lock.readLock().lock();
        try {
            if (individualDeletedMessages.size() > getConfig().getMaxUnackedRangesToPersist()) {
                return false;
            }
            return batchDeletedIndexes == null
                    || batchDeletedIndexes.size() <= getConfig().getMaxBatchDeletedIndexToPersist();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public Map<String, String> getCursorProperties() {
        return cursorProperties;
    }

    private CompletableFuture<Void> computeCursorProperties(
            final Function<Map<String, String>, Map<String, String>> updateFunction) {
        CompletableFuture<Void> updateCursorPropertiesResult = new CompletableFuture<>();

        if (!isDurable()) {
            // No store version guards the write, so the read, the function and the publication
            // run as one critical section: two concurrent updates would otherwise both succeed
            // and only one edit would survive.
            synchronized (cursorPropertiesLock) {
                final Map<String, String> newProperties;
                try {
                    // The copy also validates the result: it rejects a null map, null keys and
                    // values, and it owns the snapshot that is published and persisted.
                    newProperties = Map.copyOf(updateFunction.apply(this.cursorProperties));
                } catch (Exception e) {
                    updateCursorPropertiesResult.completeExceptionally(e);
                    return updateCursorPropertiesResult;
                }
                this.cursorProperties = newProperties;
            }
            updateCursorPropertiesResult.complete(null);
            return updateCursorPropertiesResult;
        }

        final Stat lastCursorLedgerStat;
        final Map<String, String> currentProperties;
        synchronized (cursorPropertiesLock) {
            lastCursorLedgerStat = ManagedCursorImpl.this.cursorLedgerStat;
            currentProperties = ManagedCursorImpl.this.cursorProperties;
        }

        final Map<String, String> newProperties;
        try {
            newProperties = Map.copyOf(updateFunction.apply(currentProperties));
        } catch (Exception e) {
            updateCursorPropertiesResult.completeExceptionally(e);
            return updateCursorPropertiesResult;
        }

        ManagedCursorInfo copy = new ManagedCursorInfo();
        copy.copyFrom(ManagedCursorImpl.this.managedCursorInfo);
        // A property update starts a new write from the last persisted cursor state.
        copy.clearPublication();
        copy.clearCursorProperties();
        copy.addAllCursorProperties(buildStringPropertiesMap(newProperties));

        updateCursorInfo(copy, lastCursorLedgerStat, new MetaStoreCallback<>() {
                    @Override
                    public void operationComplete(Void result, Stat stat) {
                        log.info("Updated ledger cursor");
                        // A delayed success reply can arrive after a conflict refresh or a later
                        // write has already moved the cache past this write's version. The check
                        // and the publication are atomic, so a concurrent refresh cannot install
                        // a newer snapshot in between; a committed reply too old to adopt still
                        // reports success.
                        if (adoptCursorInfoIfNotOlder(copy, stat, lastCursorLedgerStat)) {
                            deleteUnreferencedRetainedCursorLedgers(copy, stat);
                        }
                        updateCursorPropertiesResult.complete(result);
                    }

                    @Override
                    public void operationFailed(MetaStoreException e) {
                        log.error()
                                .attr("properties", newProperties)
                                .exception(e)
                                .log("Error while updating ledger cursor properties");
                        // Read first: the ownership may move between the check and the read.
                        ledger.getStore().asyncGetCursorInfo(ledger.getName(), name, new MetaStoreCallback<>() {
                            @Override
                            public void operationComplete(ManagedCursorInfo current, Stat stat) {
                                // The publication id identifies this attempt's own committed write.
                                // MetaStoreImpl stamps one on every cursor-info write; a store that
                                // stamps none cannot be recognized, and the call fails with the
                                // original error.
                                boolean ownWrite = !copy.getPublication().isEmpty()
                                        && copy.getPublication().equals(current.getPublication());
                                Runnable fail = () -> updateCursorPropertiesResult.completeExceptionally(e);
                                if (ledger.mlOwnershipChecker == null) {
                                    // Without a checker, adopt only this cursor's own write, never
                                    // another writer's version, and not once the cursor is closed.
                                    if (ownWrite) {
                                        if (!state.isClosed()
                                                && adoptCursorInfoIfNotOlder(current, stat, lastCursorLedgerStat)) {
                                            deleteUnreferencedRetainedCursorLedgers(current, stat);
                                        }
                                        updateCursorPropertiesResult.complete(null);
                                    } else {
                                        fail.run();
                                    }
                                    return;
                                }
                                FutureUtil.supplySafely(ledger.mlOwnershipChecker).whenComplete((owned, error) -> {
                                    if (error == null && Boolean.TRUE.equals(owned) && !state.isClosed()) {
                                        if (adoptCursorInfoIfNotOlder(current, stat, lastCursorLedgerStat)) {
                                            deleteUnreferencedRetainedCursorLedgers(current, stat);
                                        }
                                        if (ownWrite) {
                                            updateCursorPropertiesResult.complete(null);
                                            return;
                                        }
                                    }
                                    fail.run();
                                });
                            }

                            @Override
                            public void operationFailed(MetaStoreException readError) {
                                // Best effort: the cache keeps the pre-write state and the caller
                                // sees the original error.
                                updateCursorPropertiesResult.completeExceptionally(e);
                            }
                        });
                    }
                });

        return updateCursorPropertiesResult;
    }

    @Override
    public CompletableFuture<Void> setCursorProperties(Map<String, String> cursorProperties) {
        Map<String, String> newProperties =
                cursorProperties == null ? new HashMap<>() : new HashMap<>(cursorProperties);

        // Prohibit setting of internal properties
        Set<String> keys = newProperties.keySet();
        for (String key : keys) {
            if (key.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)) {
                return FutureUtil.failedFuture(new IllegalArgumentException(
                        "The property key can't start with " + CURSOR_INTERNAL_PROPERTY_PREFIX));
            }
        }

        return computeCursorProperties(lastRead -> {
            if (lastRead != null) {
                lastRead.forEach((k, v) -> {
                    if (k.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)) {
                        newProperties.put(k, v);
                    }
                });
            }
            return newProperties;
        });
    }

    @Override
    public CompletableFuture<Void> putCursorProperty(String key, String value) {
        return computeCursorProperties(lastRead -> {
            Map<String, String> newProperties = lastRead == null ? new HashMap<>() : new HashMap<>(lastRead);
            newProperties.put(key, value);
            return newProperties;
        });
    }

    @Override
    public CompletableFuture<Void> removeCursorProperty(String key) {
        return computeCursorProperties(lastRead -> {
            Map<String, String> newProperties = lastRead == null ? new HashMap<>() : new HashMap<>(lastRead);
            newProperties.remove(key);
            return newProperties;
        });
    }

    @Override
    public CompletableFuture<Void> updateCursorProperties(
            Function<Map<String, String>, Map<String, String>> updateFunction) {
        return computeCursorProperties(
                lastRead -> updateFunction.apply(lastRead == null ? new HashMap<>() : new HashMap<>(lastRead)));
    }

    @Override
    public boolean putProperty(String key, Long value) {
        return updateProperties(properties -> {
            if (properties != null && Objects.equals(properties.get(key), value)) {
                return properties;
            }
            Map<String, Long> newProperties = properties == null ? new HashMap<>() : new HashMap<>(properties);
            newProperties.put(key, value);
            return newProperties;
        });
    }

    @Override
    public boolean removeProperty(String key) {
        return updateProperties(properties -> {
            if (properties != null && properties.containsKey(key)) {
                Map<String, Long> newProperties = new HashMap<>(properties);
                newProperties.remove(key);
                return newProperties;
            }
            return properties;
        });
    }

    /**
     * Applies a change of the cursor properties to the last mark-delete entry and to the mark-deletes queued behind
     * a read or a metadata ledger switch. Queued entries can carry their own properties or inherit them from
     * the cursor when flushed. A queued reset replaces the acknowledgment state, including its properties,
     * so leave its snapshot unchanged.
     * <p>
     * Only the memory is updated here. A change marks the cursor as dirty, so that the next flush persists it even if
     * no acknowledgment follows.
     *
     * @param update returns the new properties for the given ones, or the given instance when nothing changes
     * @return false if the cursor has no mark-delete entry yet
     */
    private boolean updateProperties(Function<Map<String, Long>, Map<String, Long>> update) {
        synchronized (pendingMarkDeleteOps) {
            if (lastMarkDeleteEntry == null) {
                return false;
            }
            MarkDeleteEntry previous = LAST_MARK_DELETE_ENTRY_UPDATER.getAndUpdate(this,
                    last -> withUpdatedProperties(last, update));
            // Set the flag after publishing the entry because flush() clears the flag before reading the entry.
            if (lastMarkDeleteEntry != previous) {
                isDirty = true;
            }
            if (!pendingMarkDeleteOps.isEmpty()) {
                List<MarkDeleteEntry> queued = drainPendingMarkDeletes();
                for (MarkDeleteEntry entry : queued) {
                    pendingMarkDeleteOps.add(withUpdatedProperties(entry, update));
                }
            }
            return true;
        }
    }

    private MarkDeleteEntry withUpdatedProperties(MarkDeleteEntry entry,
                                                  Function<Map<String, Long>, Map<String, Long>> update) {
        if (entry.resetsCursor) {
            return entry;
        }
        Map<String, Long> newProperties = update.apply(entry.properties);
        return newProperties == entry.properties ? entry : entry.withProperties(newProperties);
    }

    /**
     * Performs the initial recovery, reading the mark-deleted position from the ledger and then calling initialize to
     * have a new opened ledger.
     */
    void recover(final VoidCallback callback) {
        // Read the meta-data ledgerId from the store
        long timestampStartReadCursorMeta = System.currentTimeMillis();
        log.info("Recovering from bookkeeper ledger cursor");
        ledger.getStore().asyncGetCursorInfo(ledger.getName(), name, new MetaStoreCallback<ManagedCursorInfo>() {
            @Override
            public void operationComplete(ManagedCursorInfo info, Stat stat) {
                updateCursorLedgerStat(info, stat, null);

                log.debug().attr("lastActive", lastActive).log("Recover cursor last active");

                Map<String, String> recoveredCursorProperties = Collections.emptyMap();
                if (info.getCursorPropertiesCount() > 0) {
                    // Recover properties map
                    recoveredCursorProperties = new HashMap<>();
                    for (int i = 0; i < info.getCursorPropertiesCount(); i++) {
                        StringProperty property = info.getCursorPropertyAt(i);
                        recoveredCursorProperties.put(property.getName(), property.getValue());
                    }
                }
                cursorProperties = recoveredCursorProperties;

                if (info.getCursorsLedgerId() == -1L) {
                    // There is no cursor ledger to read the last position from. It means the cursor has been properly
                    // closed and the last mark-delete position is stored in the ManagedCursorInfo itself.
                    Position recoveredPosition = new ImmutablePositionImpl(info.getMarkDeleteLedgerId(),
                            info.getMarkDeleteEntryId(), info.isAcknowledgedLedgerBoundary());
                    reusablePositionInfo.clear();
                    if (info.getIndividualDeletedMessagesCount() > 0) {
                        reusablePositionInfo.addAllIndividualDeletedMessages(info.getIndividualDeletedMessagesList());
                        recoverIndividualDeletedMessages(info.getIndividualDeletedMessagesCount(),
                                info::getIndividualDeletedMessageAt);
                    }
                    if (getConfig().isDeletionAtBatchIndexLevelEnabled()
                            && info.getBatchedEntryDeletionIndexInfosCount() > 0) {
                        reusablePositionInfo.addAllBatchedEntryDeletionIndexInfos(
                                info.getBatchedEntryDeletionIndexInfosList());
                        recoverBatchDeletedIndexes(info.getBatchedEntryDeletionIndexInfosCount(),
                                info::getBatchedEntryDeletionIndexInfoAt);
                    }

                    Map<String, Long> recoveredProperties =
                            recoverProperties(info.getPropertiesCount(), info::getPropertyAt);

                    recoverLastActive(info.getIdleSince());
                    recoveredCursor(recoveredPosition, recoveredProperties, recoveredCursorProperties, null);
                    callback.operationComplete();
                } else {
                    // Need to proceed and read the last entry in the specified ledger to find out the last position
                    log.info().attr("cursorLedgerId", info.getCursorsLedgerId())
                            .attr("read cursor metadata costs",
                                System.currentTimeMillis() - timestampStartReadCursorMeta)
                            .log("Meta-data recover from ledger");
                    recoverFromLedger(info, callback);
                }
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                callback.operationFailed(e);
            }
        });
    }

    protected void recoverFromLedger(final ManagedCursorInfo info, final VoidCallback callback) {
        // Read the acknowledged position from the metadata ledger, then create
        // a new ledger and write the position into it
        ledger.mbean.startCursorLedgerOpenOp();
        long ledgerId = info.getCursorsLedgerId();
        // If the cursor ledger cannot be read, the cursor is rolled back to the position snapshotted in
        // ManagedCursorInfo. The properties saved alongside that snapshot must be carried over: initialize()
        // persists whatever map it receives, so passing an empty map would durably wipe them out.
        Map<String, Long> rollbackProperties = recoverProperties(info.getPropertiesCount(), info::getPropertyAt);
        long startTimestampOpeningLedger = System.currentTimeMillis();
        OpenCallback openCallback = (rc, lh, ctx) -> {
            log.info().attr("ledgerId", ledgerId).attr("rc", rc)
                    .attr("cost ms", System.currentTimeMillis() - startTimestampOpeningLedger)
                    .log("Opened ledger of recover cursor from metadata stored in BK");
            if (isBkErrorNotRecoverable(rc) || (rc != BKException.Code.OK && ledgerForceRecovery)) {
                log.error()
                        .attr("ledgerId", ledgerId)
                        .attr("errorMessage", BKException.getMessage(rc))
                        .log("Error opening metadata ledger");
                // Rewind to the oldest entry available
                rollBackToMetadataPosition(info, rollbackProperties, callback);
                return;
            } else if (rc != BKException.Code.OK) {
                log.warn()
                        .attr("ledgerId", ledgerId)
                        .attr("errorMessage", BKException.getMessage(rc))
                        .log("Error opening metadata ledger");
                callback.operationFailed(new ManagedLedgerException(BKException.getMessage(rc)));
                return;
            }

            // Read the last entry in the ledger
            long lastEntryInLedger = lh.getLastAddConfirmed();

            if (lastEntryInLedger < 0) {
                log.warn().attr("ledgerId", ledgerId).log("Error reading from metadata ledger: no entries in ledger");
                ManagedLedgerImpl.closeReadHandleAsync(lh, log);
                // Rewind to last cursor snapshot available
                rollBackToMetadataPosition(info, rollbackProperties, callback);
                return;
            }

            lh.asyncReadEntries(lastEntryInLedger, lastEntryInLedger, (rc1, lh1, seq, ctx1) -> {
                log.debug().attr("rc", rc1).attr("entryId", lh1.getLastAddConfirmed()).log("readComplete");
                if (isBkErrorNotRecoverable(rc1) || (rc1 != BKException.Code.OK && ledgerForceRecovery)) {
                    ManagedLedgerImpl.closeReadHandleAsync(lh, log);
                    log.error()
                            .attr("ledgerId", ledgerId)
                            .attr("errorMessage", BKException.getMessage(rc1))
                            .log("Error reading from metadata ledger");
                    // Rewind to the oldest entry available
                    rollBackToMetadataPosition(info, rollbackProperties, callback);
                    return;
                } else if (rc1 != BKException.Code.OK) {
                    ManagedLedgerImpl.closeReadHandleAsync(lh, log);
                    log.warn()
                            .attr("ledgerId", ledgerId)
                            .attr("errorMessage", BKException.getMessage(rc1))
                            .log("Error reading from metadata ledger");

                    callback.operationFailed(createManagedLedgerException(rc1));
                    return;
                }

                try {
                    LedgerEntry entry = seq.nextElement();
                    mbean.addReadCursorLedgerSize(entry.getLength());
                    PositionInfo positionInfo = reusablePositionInfo;
                    positionInfo.parseFrom(entry.getEntry());
                    // The checkpoint outlives this read. Do not retain the serialized ledger entry as well.
                    positionInfo.materialize();

                    Map<String, Long> recoveredProperties =
                            recoverProperties(positionInfo.getPropertiesCount(), positionInfo::getPropertyAt);

                    Position position = new ImmutablePositionImpl(positionInfo.getLedgerId(),
                            positionInfo.getEntryId(), positionInfo.isAcknowledgedLedgerBoundary());
                    recoverIndividualDeletedMessages(positionInfo);
                    if (getConfig().isDeletionAtBatchIndexLevelEnabled()
                            && positionInfo.getBatchedEntryDeletionIndexInfosCount() > 0) {
                        recoverBatchDeletedIndexes(positionInfo.getBatchedEntryDeletionIndexInfosCount(),
                                positionInfo::getBatchedEntryDeletionIndexInfoAt);
                    }
                    recoverLastActive(positionInfo.getIdleSince());
                    recoveredCursor(position, recoveredProperties, cursorProperties, lh);
                } catch (Exception e) {
                    // Recovery owns the handle until recoveredCursor transfers it to the cursor.
                    if (cursorLedger != lh) {
                        ManagedLedgerImpl.closeReadHandleAsync(lh, log);
                    }
                    callback.operationFailed(new ManagedLedgerException(e));
                    return;
                }
                callback.operationComplete();
            }, null);
        };
        try {
            bookkeeper.newOpenLedgerOp()
                    .withRecovery(true)
                    .withLedgerId(ledgerId)
                    .withDigestType(digestType.toApiDigestType())
                    .withPassword(getConfig().getPassword())
                    .withKeepUpdateMetadata(true)
                    .withLoggerContext(log)
                    .withOrderingKey(ledger.getName())
                    .execute()
                    .whenComplete((rh, ex) ->
                            ManagedLedgerImpl.completeOpenCallback(log, ledgerId, openCallback, rh, ex));
        } catch (Throwable t) {
            log.error().attr("ledgerId", ledgerId).exception(t).log("Encountered error on opening cursor ledger");
            openCallback.openComplete(BKException.Code.UnexpectedConditionException, null, null);
        }
    }

    /**
     * Rolls the cursor back to the position snapshotted in the ManagedCursorInfo, because the cursor ledger that it
     * references cannot be used, and deletes that ledger once the cursor z-node no longer references it.
     */
    private void rollBackToMetadataPosition(ManagedCursorInfo info, Map<String, Long> properties,
                                            VoidCallback callback) {
        long oldLedgerId = info.getCursorsLedgerId();
        initialize(getRollbackPosition(info), properties, cursorProperties, new VoidCallback() {
            @Override
            public void operationComplete() {
                callback.operationComplete();
                // The cursor does not keep a handle to this ledger, so no later ledger switch or close deletes it.
                asyncDeleteLedger(oldLedgerId, DEFAULT_LEDGER_DELETE_RETRIES);
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                // The cursor z-node may still reference the ledger, so the next recovery needs it.
                callback.operationFailed(exception);
            }
        });
    }

    public void recoverIndividualDeletedMessages(PositionInfo positionInfo) {
        if (positionInfo.getIndividualDeletedMessagesCount() > 0) {
            recoverIndividualDeletedMessages(positionInfo.getIndividualDeletedMessagesCount(),
                    positionInfo::getIndividualDeletedMessageAt);
        } else if (positionInfo.getIndividualDeletedMessageRangesCount() > 0) {
            lock.writeLock().lock();
            try {
                individualDeletedMessages.build(decodeIndividualAckRanges(positionInfo));
            } catch (Exception e) {
                log.warn().exception(e).log("Failed to recover individualDeletedMessages from serialized data");
            } finally {
                lock.writeLock().unlock();
            }
        }
    }

    private static Map<Long, long[]> decodeIndividualAckRanges(PositionInfo positionInfo) {
        Map<Long, long[]> rangeMap = new HashMap<>(positionInfo.getIndividualDeletedMessageRangesCount());
        for (int i = 0; i < positionInfo.getIndividualDeletedMessageRangesCount(); i++) {
            LongListMap list = positionInfo.getIndividualDeletedMessageRangeAt(i);
            long[] values = new long[list.getValuesCount()];
            for (int idx = 0; idx < values.length; idx++) {
                values[idx] = list.getValueAt(idx);
            }
            rangeMap.put(list.getKey(), values);
        }
        return rangeMap;
    }

    // Only a failed append needs a second encoding. Metadata stores explicit ranges even if
    // BookKeeper uses bitmaps. Decode the submitted bytes without touching live ACKs or dirty keys.
    private static PositionInfo submittedAcknowledgments(byte[] data) {
        PositionInfo submitted = new PositionInfo();
        submitted.parseFrom(data);
        if (submitted.getIndividualDeletedMessageRangesCount() > 0) {
            PositionRangeSet ranges = new PositionRangeSet(positionRangeConverter, false);
            ranges.build(decodeIndividualAckRanges(submitted));
            ranges.forEachRawRange((lowerKey, lowerValue, upperKey, upperValue) -> {
                MessageRange range = submitted.addIndividualDeletedMessage();
                range.setLowerEndpoint().setLedgerId(lowerKey).setEntryId(lowerValue);
                range.setUpperEndpoint().setLedgerId(upperKey).setEntryId(upperValue);
                return true;
            });
        }
        return submitted;
    }

    // Adds the ranges to the position info's range messages, which the reused position info keeps with their arrays,
    // instead of building new messages and copying them in
    private void addIndividualDeletedMessageRanges(PositionInfo pi, Map<Long, long[]> properties) {
        int serializedSize = 0;
        for (Map.Entry<Long, long[]> entry : properties.entrySet()) {
            long[] ranges = entry.getValue();
            if (ranges == null || ranges.length <= 0) {
                continue;
            }
            LongListMap lm = pi.addIndividualDeletedMessageRange().setKey(entry.getKey());
            for (long range : ranges) {
                lm.addValue(range);
            }
            serializedSize += lm.getSerializedSize();
        }
        individualDeletedMessagesSerializedSize = serializedSize;
    }

    static Map<String, Long> recoverProperties(int count, IntFunction<LongProperty> accessor) {
        Map<String, Long> properties = Collections.emptyMap();
        if (count > 0) {
            // Recover properties map
            properties = new HashMap<>();
            for (int i = 0; i < count; i++) {
                LongProperty property = accessor.apply(i);
                properties.put(property.getName(), property.getValue());
            }
        }
        return properties;
    }

    @VisibleForTesting
    void recoverIndividualDeletedMessages(int count, IntFunction<MessageRange> accessor) {
        lock.writeLock().lock();
        try {
            individualDeletedMessages.clear();
            for (int i = 0; i < count; i++) {
                addIndividualAckRange(individualDeletedMessages, accessor.apply(i));
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    // Older cursors can have one range spanning multiple ledgers.
    private void addIndividualAckRange(PositionRangeSet target, MessageRange messageRange) {
        NestedPositionInfo lowerEndpoint = messageRange.getLowerEndpoint();
        NestedPositionInfo upperEndpoint = messageRange.getUpperEndpoint();

        if (lowerEndpoint.getLedgerId() == upperEndpoint.getLedgerId()) {
            target.addOpenClosed(lowerEndpoint.getLedgerId(), lowerEndpoint.getEntryId(),
                    upperEndpoint.getLedgerId(), upperEndpoint.getEntryId());
        } else {
            // Store message ranges after splitting them by ledger ID
            LedgerInfo lowerEndpointLedgerInfo = ledger.getLedgersInfo().get(lowerEndpoint.getLedgerId());
            if (lowerEndpointLedgerInfo != null) {
                target.addOpenClosed(lowerEndpoint.getLedgerId(), lowerEndpoint.getEntryId(),
                        lowerEndpoint.getLedgerId(), lowerEndpointLedgerInfo.getEntries() - 1);
            } else {
                log.warn()
                        .attr("ledgerId", lowerEndpoint.getLedgerId())
                        .attr("entryId", lowerEndpoint.getEntryId())
                        .log("No ledger info of lower endpoint");
            }

            for (LedgerInfo li : ledger.getLedgersInfo()
                    .subMap(lowerEndpoint.getLedgerId(), false, upperEndpoint.getLedgerId(), false).values()) {
                target.addOpenClosed(li.getLedgerId(), -1, li.getLedgerId(), li.getEntries() - 1);
            }

            target.addOpenClosed(upperEndpoint.getLedgerId(), -1,
                    upperEndpoint.getLedgerId(), upperEndpoint.getEntryId());
        }
    }

    private static BitSet decodeBatchAck(BatchedEntryDeletionIndexInfo info) {
        long[] array = new long[info.getDeleteSetsCount()];
        for (int i = 0; i < array.length; i++) {
            array[i] = info.getDeleteSetAt(i);
        }
        return BitSet.valueOf(array);
    }

    private void recoverBatchDeletedIndexes(int count, IntFunction<BatchedEntryDeletionIndexInfo> accessor) {
        Objects.requireNonNull(batchDeletedIndexes);
        lock.writeLock().lock();
        try {
            this.batchDeletedIndexes.clear();
            for (int i = 0; i < count; i++) {
                BatchedEntryDeletionIndexInfo batchDeletedIndexInfo = accessor.apply(i);
                if (batchDeletedIndexInfo.getDeleteSetsCount() > 0) {
                    var key = batchDeletedIndexInfo.getPosition();
                    batchDeletedIndexes.put(PositionFactory.create(key.getLedgerId(), key.getEntryId()),
                            decodeBatchAck(batchDeletedIndexInfo));
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void recoveredCursor(Position position, Map<String, Long> properties,
                                 Map<String, String> cursorProperties,
                                 LedgerHandle recoveredFromCursorLedger) {
        // if the position was at a ledger that didn't exist (since it will be deleted if it was previously empty),
        // we need to move to the next existing ledger
        if (position.getEntryId() == -1L && !ledger.ledgerExists(position.getLedgerId())) {
            Long nextExistingLedger = ledger.getNextValidLedger(position.getLedgerId());
            if (nextExistingLedger == null) {
                log.info().attr("position", position).log("Couldn't find next valid ledger for recovery");
            }
            position = nextExistingLedger != null ? new ImmutablePositionImpl(nextExistingLedger, -1,
                    position.isAcknowledgedLedgerBoundary()) : position;
        }
        Pair<Position, Long> lastPositionAndCounter = ledger.getLastPositionAndCounter();
        Position lastPosition = lastPositionAndCounter.getLeft();
        if (position.compareTo(lastPosition) > 0) {
            log.warn()
                    .attr("position", position)
                    .attr("lastPosition", lastPosition)
                    .log("Current position is ahead of last position");
            position = lastPosition;
        }
        log.info().attr("position", position).log("Recovered cursor");
        synchronized (cursorPropertiesLock) {
            this.cursorProperties = cursorProperties == null ? Collections.emptyMap() : cursorProperties;
        }
        // Initialize the counter such that the difference between the entries added to the ML and the
        // messagesConsumed is the backlog. Entries may already have been added if the recovery was lazy.
        messagesConsumedCounter = lastPositionAndCounter.getRight()
                - getNumberOfEntries(Range.openClosed(position, lastPosition));
        markDeletePosition = position;
        persistentMarkDeletePosition = position;
        inProgressMarkDeletePersistPosition = null;
        readPosition = ledger.getNextValidPosition(position);
        ledger.onCursorReadPositionUpdated(this, readPosition);
        lastMarkDeleteEntry = new MarkDeleteEntry(markDeletePosition, properties, null, null);
        // assign cursor-ledger so, it can be deleted when new ledger will be switched
        synchronized (this) {
            this.cursorLedger = recoveredFromCursorLedger;
            this.isCursorLedgerReadOnly = true;
        }
        changeStateIfNotClosed(State.NoLedger);
    }

    /**
     * Change the state of the cursor if it is not already considered closed.
     * This is to prevent invalid state transitions when the cursor is already closed.
     *
     * @param newState The new state to set
     * @return The previous state of the cursor
     */
    private State changeStateIfNotClosed(State newState) {
        return STATE_UPDATER.getAndUpdate(this, current -> {
            if (current.isClosed()) {
                return current;
            }
            return newState;
        });
    }

    void initialize(Position position, Map<String, Long> properties, Map<String, String> cursorProperties,
                    final VoidCallback callback) {
        boolean newCursor = cursorLedgerStat == null;
        recoveredCursor(position, properties, cursorProperties, null);
        log.debug()
                .attr("messagesConsumedCounter", messagesConsumedCounter)
                .attr("markDeletePosition", markDeletePosition)
                .attr("readPosition", readPosition)
                .log("Cursor initialized");
        persistPositionMetaStore(cursorLedger != null ? cursorLedger.getId() : -1L, position, properties,
                new MetaStoreCallback<>() {
                    @Override
                    public void operationComplete(Void result, Stat stat) {
                        changeStateIfNotClosed(State.NoLedger);
                        callback.operationComplete();
                    }
                    @Override
                    public void operationFailed(MetaStoreException e) {
                        if (newCursor && e instanceof MetaStoreException.BadVersionException) {
                            // The cursor exists in the metadata store, for example because another owner created it
                            // after this ledger loaded its cursors. Recover it instead of replacing it.
                            recoverExistingCursor(callback);
                        } else {
                            callback.operationFailed(e);
                        }
                    }
        }, false);
    }

    boolean isRecoveredFromExistingCursor() {
        return recoveredFromExistingCursor;
    }

    private void recoverExistingCursor(final VoidCallback callback) {
        if (ledger.mlOwnershipChecker == null) {
            recoverExistingCursorIfOpen(callback);
            return;
        }
        FutureUtil.supplySafely(ledger.mlOwnershipChecker).whenComplete((owned, error) -> {
            if (error != null) {
                callback.operationFailed(ManagedLedgerException.getManagedLedgerException(
                        FutureUtil.unwrapCompletionException(error)));
            } else if (Boolean.TRUE.equals(owned)) {
                recoverExistingCursorIfOpen(callback);
            } else {
                callback.operationFailed(new ManagedLedgerFencedException(
                        "Managed ledger " + ledger.getName() + " is not owned by this broker"));
            }
        });
    }

    private void recoverExistingCursorIfOpen(VoidCallback callback) {
        if (state.isClosed()) {
            callback.operationFailed(new CursorAlreadyClosedException(name + " cursor already closed"));
            return;
        }
        recoveredFromExistingCursor = true;
        recover(callback);
    }

    @Override
    public List<Entry> readEntries(int numberOfEntriesToRead) throws InterruptedException, ManagedLedgerException {
        checkArgument(numberOfEntriesToRead > 0);

        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
            List<Entry> entries = null;
        }

        final Result result = new Result();

        asyncReadEntries(numberOfEntriesToRead, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                result.entries = entries;
                counter.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }

        }, null, PositionFactory.LATEST);

        counter.await();

        if (result.exception != null) {
            throw result.exception;
        }

        return result.entries;
    }

    @Override
    public void asyncReadEntries(final int numberOfEntriesToRead, final ReadEntriesCallback callback,
                                 final Object ctx, Position maxPosition) {
        asyncReadEntries(numberOfEntriesToRead, NO_MAX_SIZE_LIMIT, callback, ctx, maxPosition);
    }

    @Override
    public void asyncReadEntries(int numberOfEntriesToRead, long maxSizeBytes, ReadEntriesCallback callback,
                                 Object ctx, Position maxPosition) {
        asyncReadEntriesWithSkip(numberOfEntriesToRead, maxSizeBytes, callback, ctx, maxPosition, null);
    }

    @Override
    public void asyncReadEntriesWithSkip(int numberOfEntriesToRead, long maxSizeBytes, ReadEntriesCallback callback,
                                 Object ctx, Position maxPosition, Predicate<Position> skipCondition) {
        startRead(readGeneration, numberOfEntriesToRead, maxSizeBytes, callback, ctx, maxPosition,
                skipCondition, false);
    }

    /** Continue an asynchronous broker operation only if its original cursor generation is still current. */
    public CompletableFuture<List<Entry>> readEntriesIfCurrent(Object generation, int count, long bytes,
                                                               Position max, boolean wait) {
        CompletableFuture<List<Entry>> future = new CompletableFuture<>();
        try {
            startRead(generation, count, bytes, new ReadEntriesCallback() {
                @Override
                public void readEntriesComplete(List<Entry> entries, Object ctx) {
                    if (!future.complete(entries)) {
                        EntryImpl.releaseDiscarded(entries);
                    }
                }

                @Override
                public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                    future.completeExceptionally(exception);
                }
            }, null, max, null, wait);
        } catch (Throwable error) {
            future.completeExceptionally(error);
        }
        return future;
    }

    private void startRead(Object expectedGeneration, int count, long maxSizeBytes, ReadEntriesCallback callback,
                           Object ctx, Position maxPosition, Predicate<Position> skipCondition, boolean wait) {
        checkArgument(count > 0);
        ReadGeneration generation = readGeneration;
        if (isClosed()) {
            callback.readEntriesFailed(new CursorAlreadyClosedException("Cursor was already closed"), ctx);
            return;
        }
        if (generation != expectedGeneration) {
            callback.readEntriesComplete(Collections.emptyList(), ctx);
            return;
        }

        int limit = applyMaxSizeCap(count, maxSizeBytes);
        boolean defer = wait && (!hasMoreEntries()
                || (maxPosition != null && maxPosition.compareTo(readPosition) < 0));
        if (!defer && !generation.acquire()) {
            callback.readEntriesFailed(new ManagedLedgerException.ConcurrentWaitCallbackException(), ctx);
            return;
        }
        OpReadEntry op;
        try {
            Predicate<Position> skip = skipCondition == null ? skipDeleted : skipCondition.or(skipDeleted);
            op = OpReadEntry.create(this, readPosition, limit, maxSizeBytes, callback, ctx, maxPosition, skip, true);
            op.generation = generation;
            op.skipOnlyMessageDeleted = skipCondition == null;
        } catch (Throwable t) {
            if (!defer) {
                generation.release();
            }
            callback.readEntriesFailed(getManagedLedgerException(t), ctx);
            return;
        }
        if (defer) {
            registerWaitingRead(op, callback, ctx);
        } else {
            op.ownsRead = true;
            readOperationStarted();
            ledger.asyncReadEntries(op);
        }
    }

    @Override
    public Entry getNthEntry(int n, IndividualDeletedEntries deletedEntries)
            throws InterruptedException, ManagedLedgerException {

        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
            Entry entry = null;
        }

        final Result result = new Result();

        asyncGetNthEntry(n, deletedEntries, new ReadEntryCallback() {

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }

            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                result.entry = entry;
                counter.countDown();
            }

            @Override
            public String toString() {
                return String.format("Cursor [%s] get Nth entry", ManagedCursorImpl.this);
            }
        }, null);

        counter.await(ledger.getConfig().getMetadataOperationsTimeoutSeconds(), TimeUnit.SECONDS);

        if (result.exception != null) {
            throw result.exception;
        }

        return result.entry;
    }

    @Override
    public void asyncGetNthEntry(int n, IndividualDeletedEntries deletedEntries, ReadEntryCallback callback,
            Object ctx) {
        checkArgument(n > 0);
        if (isClosed()) {
            callback.readEntryFailed(new ManagedLedgerException
                    .CursorAlreadyClosedException("Cursor was already closed"), ctx);
            return;
        }

        Position positionAfterN = null;
        lock.readLock().lock();
        try {
            Position currentMarkDeletePosition = markDeletePosition;
            Position startPosition = ledger.getNextValidPosition(currentMarkDeletePosition);
            Position endPosition = ledger.getLastPosition();
            if (startPosition.compareTo(endPosition) <= 0
                    && getNumberOfEntries(Range.closed(startPosition, endPosition)) >= n) {
                positionAfterN = getPositionAfterMarkDelete(currentMarkDeletePosition, n, deletedEntries);
            }
        } finally {
            lock.readLock().unlock();
        }
        if (positionAfterN != null) {
            ledger.asyncReadEntry(positionAfterN, callback, ctx);
        } else {
            callback.readEntryComplete(null, ctx);
        }
    }

    @Override
    public List<Entry> readEntriesOrWait(int numberOfEntriesToRead)
            throws InterruptedException, ManagedLedgerException {
        return readEntriesOrWait(numberOfEntriesToRead, NO_MAX_SIZE_LIMIT);
    }

    @Override
    public List<Entry> readEntriesOrWait(int numberOfEntriesToRead, long maxSizeBytes)
            throws InterruptedException, ManagedLedgerException {
        checkArgument(numberOfEntriesToRead > 0);

        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
            List<Entry> entries = null;
        }

        final Result result = new Result();

        asyncReadEntriesOrWait(numberOfEntriesToRead, maxSizeBytes, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                result.entries = entries;
                counter.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }

        }, null, PositionFactory.LATEST);

        counter.await();

        if (result.exception != null) {
            throw result.exception;
        }

        return result.entries;
    }

    @Override
    public void asyncReadEntriesOrWait(int numberOfEntriesToRead, ReadEntriesCallback callback, Object ctx,
                                       Position maxPosition) {
        asyncReadEntriesOrWait(numberOfEntriesToRead, NO_MAX_SIZE_LIMIT, callback, ctx, maxPosition);
    }

    @Override
    public void asyncReadEntriesOrWait(int maxEntries, long maxSizeBytes, ReadEntriesCallback callback, Object ctx,
                                       Position maxPosition) {
        asyncReadEntriesWithSkipOrWait(maxEntries, maxSizeBytes, callback, ctx, maxPosition, null);
    }

    @Override
    public void asyncReadEntriesWithSkipOrWait(int maxEntries, ReadEntriesCallback callback,
                                               Object ctx, Position maxPosition,
                                               Predicate<Position> skipCondition) {
        asyncReadEntriesWithSkipOrWait(maxEntries, NO_MAX_SIZE_LIMIT, callback, ctx, maxPosition, skipCondition);
    }

    @Override
    public void asyncReadEntriesWithSkipOrWait(int maxEntries, long maxSizeBytes, ReadEntriesCallback callback,
                                               Object ctx, Position maxPosition,
                                               Predicate<Position> skipCondition) {
        startRead(readGeneration, maxEntries, maxSizeBytes, callback, ctx, maxPosition, skipCondition, true);
    }

    public void asyncReadEntriesIfCurrent(Object generation, int count, long bytes, ReadEntriesCallback callback,
                                          Object ctx, Position max, Predicate<Position> skip) {
        startRead(generation, count, bytes, callback, ctx, max, skip, true);
    }

    private void registerWaitingRead(OpReadEntry op, ReadEntriesCallback callback, Object ctx) {
        WaitingRead waitingRead = new WaitingRead(op);
        boolean current;
        boolean registered;
        lock.readLock().lock();
        try {
            current = isCurrentRead(op.generation);
            op.ownsRead = current && op.generation.acquire();
            registered = op.ownsRead && WAITING_READ_OP_UPDATER.compareAndSet(this, null, waitingRead);
        } finally {
            lock.readLock().unlock();
        }
        if (!registered) {
            op.recycle();
            if (isClosed()) {
                callback.readEntriesFailed(new CursorAlreadyClosedException("Cursor was already closed"), ctx);
            } else if (!current) {
                callback.readEntriesComplete(Collections.emptyList(), ctx);
            } else {
                callback.readEntriesFailed(new ManagedLedgerException.ConcurrentWaitCallbackException(), ctx);
            }
            return;
        }
        int delay = getConfig().getNewEntriesCheckDelayInMillis();
        if (delay > 0) {
            try {
                ledger.scheduleNewEntriesCheck(() -> checkForNewEntries(waitingRead, callback, ctx), delay);
            } catch (RejectedExecutionException rejected) {
                failWaitingRead(waitingRead, getManagedLedgerException(rejected));
            }
        } else {
            checkForNewEntries(waitingRead, callback, ctx);
        }
    }

    // Both the delayed check and the notification path refresh the physical start after claiming a wait.
    private void dispatchWaitingRead(OpReadEntry op) {
        if (isClosed()) {
            op.failWaitingRead(new CursorAlreadyClosedException("Cursor is closing"));
        } else if (op.generation != readGeneration) {
            op.completeWaitingRead();
        } else {
            try {
                if (ledger.isTerminationComplete() && !hasMoreEntries()) {
                    op.endOfTopic();
                    return;
                }
                op.startAt(readPosition);
            } catch (Throwable error) {
                op.failWaitingRead(getManagedLedgerException(error));
                return;
            }
            readOperationStarted();
            ledger.asyncReadEntries(op);
        }
    }

    // Once registered, the OpReadEntry may be claimed, completed and recycled by another thread, and the pool may
    // hand the same instance to a later registration. Its fields can only be accessed after this check has claimed
    // its own registration by removing exactly this WaitingRead from waitingReadOp.
    private void checkForNewEntries(WaitingRead waitingRead, ReadEntriesCallback callback, Object ctx) {
        if (waitingReadOp != waitingRead) {
            return;
        }
        int opReadId = waitingRead.opReadId;
        try {
            log.debug().attr("opReadId", opReadId).log("Re-trying the read for op id");

            if (isClosed()) {
                failWaitingRead(waitingRead, new CursorAlreadyClosedException("Cursor was already closed"));
                return;
            }

            // Without a registration, the read has to start even if these entries are acknowledged meanwhile, for
            // example because the backlog is cleared: nothing else would wake it up. It then ends without entries.
            boolean terminationComplete = false;
            boolean moreEntries = hasMoreEntries();
            if (moreEntries) {
                log.debug("Skipping notification registering, entries available");
            } else {
                log.debug("Still no entries available, registering for notification");
                // Let the managed ledger know we want to be notified whenever a new entry is published
                ledger.addWaitingCursor(this);
                // Observe termination before the final check so it cannot use a stale view of the last entry.
                terminationComplete = ledger.isTerminationComplete();
                // Check again the entries count, since an entry could have been written between the time we
                // checked and the time we've asked to be notified by managed ledger
                moreEntries = hasMoreEntries();
            }

            if (moreEntries) {
                log.debug("Found more entries");
                // Try to cancel the notification request. Only this registration can be claimed: a cancelled and
                // replaced read installs a new WaitingRead, even when it reuses the same OpReadEntry instance.
                if (WAITING_READ_OP_UPDATER.compareAndSet(this, waitingRead, null)) {
                    dispatchWaitingRead(waitingRead.op);
                } else {
                    log.debug().attr("opReadId", opReadId).log("Notification was already cancelled for op id");
                }
            } else if (terminationComplete) {
                synchronized (registerToWaitingCursorsLock) {
                    if (!WAITING_READ_OP_UPDATER.compareAndSet(this, waitingRead, null)) {
                        return;
                    }
                    // The wait owns no in-flight I/O. Release the read slot before unregistering,
                    // so a replacement can claim it and then register after our removal.
                    waitingRead.op.recycle();
                    try {
                        ledger.removeWaitingCursor(this);
                    } catch (RuntimeException error) {
                        log.warn().exception(error).log("Unable to unregister terminal cursor wait");
                    }
                }
                try {
                    callback.readEntriesFailed(new NoMoreEntriesToReadException("Topic was terminated"), ctx);
                } catch (Throwable error) {
                    // An observer failure is not a second completion of the terminal read.
                    log.debug().exception(error).log("Terminal read callback failed");
                }
            }
        } catch (Throwable t) {
            failWaitingRead(waitingRead, new ManagedLedgerException(t));
        }
    }

    void failWaitingRead(WaitingRead waitingRead, ManagedLedgerException exception) {
        // A cancellation, notification or close may already have claimed this registration.
        if (WAITING_READ_OP_UPDATER.compareAndSet(this, waitingRead, null)) {
            waitingRead.op.failWaitingRead(exception);
        }
    }

    @Override
    public boolean isClosed() {
        return state.isClosed();
    }

    boolean isMarkedForDeletion() {
        State current = state;
        return current.isDeletingOrDeleted() || current == State.DeletingFailed;
    }

    @Override
    public boolean cancelPendingReadRequest() {
        log.debug("Cancel pending read request");
        final WaitingRead waitingRead = WAITING_READ_OP_UPDATER.getAndUpdate(this, current -> {
            if (current == WAITING_READ_FOR_CLOSED_CURSOR) {
                return current;
            }
            return null;
        });
        if (waitingRead == null || waitingRead == WAITING_READ_FOR_CLOSED_CURSOR) {
            return false;
        }
        waitingRead.op.recycle();
        return true;
    }

    public boolean hasPendingReadRequest() {
        WaitingRead waitingRead = WAITING_READ_OP_UPDATER.get(this);
        return waitingRead != null && waitingRead != WAITING_READ_FOR_CLOSED_CURSOR;
    }

    @Override
    public boolean hasMoreEntries() {
        // If writer and reader are on the same ledger, we just need to compare the entry id to know if we have more
        // entries.
        // If they are on different ledgers we have 2 cases :
        // * Writer pointing to valid entry --> should return true since we have available entries
        // * Writer pointing to "invalid" entry -1 (meaning no entries in that ledger) --> Need to check if the reader
        // is
        // at the last entry in the previous ledger
        Position writerPosition = ledger.getLastPosition();
        if (writerPosition.getEntryId() != -1) {
            return readPosition.compareTo(writerPosition) <= 0;
        } else {
            // Fall back to checking the number of entries to ensure we are at the last entry in ledger and no ledgers
            // are in the middle
            return getNumberOfEntries() > 0;
        }
    }

    @Override
    public long getNumberOfEntries() {
        Position readPos = readPosition;
        Position lastPosition = ledger.getLastPosition();
        Position nextPosition = lastPosition.getNext();
        if (readPos.compareTo(lastPosition) > 0) {
            log.debug()
                    .attr("readPosition", readPos)
                    .attr("lastPosition", lastPosition)
                    .log("Read position is ahead of last position, no entries to read");
            return 0;
        } else {
            return getNumberOfEntries(Range.closedOpen(readPos, nextPosition));
        }
    }

    @Override
    public long getNumberOfEntriesSinceFirstNotAckedMessage() {
        // sometimes for already caught up consumer: due to race condition markDeletePosition > readPosition. so,
        // validate it before preparing range
        Position markDeletePosition = this.markDeletePosition;
        Position readPosition = this.readPosition;
        return (markDeletePosition != null && readPosition != null && markDeletePosition.compareTo(readPosition) < 0)
                ? ledger.getNumberOfEntries(Range.openClosed(markDeletePosition, readPosition))
                : 0;
    }

    @Override
    public int getTotalNonContiguousDeletedMessagesRange() {
        lock.readLock().lock();
        try {
            return individualDeletedMessages.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public int getNonContiguousDeletedMessagesRangeSerializedSize() {
        return this.individualDeletedMessagesSerializedSize;
    }

    @Override
    public long getEstimatedSizeSinceMarkDeletePosition() {
        Position markDeletePosition = this.markDeletePosition;
        Position lastPosition = ledger.getLastPosition();
        if (markDeletePosition == null || markDeletePosition.compareTo(lastPosition) == 0) {
            return 0;
        }
        if (markDeletePosition.compareTo(lastPosition) > 0) {
            if (!ledger.ledgerExists(lastPosition.getLedgerId())
                    || isMarkDeletePositionAtStartOfCurrentLedger(markDeletePosition)) {
                return 0;
            }
            throw new IllegalArgumentException(String.format(
                    "Cursor %s mark-delete position %s is ahead of the last position %s for managed ledger %s",
                    name, markDeletePosition, lastPosition, ledger.getName()));
        }

        long totalSize = ledger.estimateBacklogFromPosition(markDeletePosition);

        // Need to subtract size of individual deleted messages
        log.debug()
                .attr("markDeletePosition", markDeletePosition)
                .attr("totalSize", totalSize)
                .log("Calculating backlog size");

        // Get count of individually deleted entries in the backlog range
        long deletedCount = 0;
        lock.readLock().lock();
        try {
            Range<Position> backlogRange = Range.openClosed(markDeletePosition, lastPosition);
            deletedCount = individualDeletedMessages.cardinality(
                    backlogRange.lowerEndpoint().getLedgerId(), backlogRange.lowerEndpoint().getEntryId(),
                    backlogRange.upperEndpoint().getLedgerId(), backlogRange.upperEndpoint().getEntryId());
        } finally {
            lock.readLock().unlock();
        }

        if (deletedCount == 0) {
            return totalSize;
        }

        // Estimate size by using average entry size from the backlog range
        Range<Position> backlogRange = Range.openClosed(markDeletePosition, lastPosition);
        long totalEntriesInBacklog = ledger.getNumberOfEntries(backlogRange);

        if (totalEntriesInBacklog <= deletedCount || totalEntriesInBacklog == 0) {
            // Should not happen, but avoid division by zero
            log.warn()
                    .attr("totalEntriesInBacklog", totalEntriesInBacklog)
                    .attr("deletedCount", deletedCount)
                    .log("Inconsistent backlog state");
            return Math.max(0, totalSize);  // Return the total size and log the issue
        }

        // Calculate average size in the backlog range
        long averageSize = totalSize / totalEntriesInBacklog;

        // Subtract size of deleted entries
        long deletedSize = deletedCount * averageSize;
        long adjustedSize = totalSize - deletedSize;

        log.debug()
                .attr("totalSize", totalSize)
                .attr("deletedCount", deletedCount)
                .attr("averageSize", averageSize)
                .attr("deletedSize", deletedSize)
                .attr("adjustedSize", adjustedSize)
                .log("Adjusted backlog size");

        return adjustedSize;
    }

    private boolean isMarkDeletePositionAtStartOfCurrentLedger(Position markDeletePosition) {
        // The caller has already checked that mark-delete is ahead of the last confirmed position.
        // Rollover can move the cursor to this sentinel while the first add is still pending;
        // currentLedgerEntries includes pending adds, so it cannot identify this state.
        LedgerHandle currentLedger = ledger.currentLedger;
        return currentLedger != null
                && markDeletePosition.getLedgerId() == currentLedger.getId()
                && markDeletePosition.getEntryId() == -1;
    }

    private long getNumberOfEntriesInBacklog() {
        if (markDeletePosition.compareTo(ledger.getLastPosition()) >= 0) {
            return 0;
        }
        return getNumberOfEntries(Range.openClosed(markDeletePosition, ledger.getLastPosition()));
    }

    @Override
    public long getNumberOfEntriesInBacklog(boolean isPrecise) {
        log.debug()
                .attr("value", ManagedLedgerImpl.ENTRIES_ADDED_COUNTER_UPDATER.get(ledger))
                .attr("messagesConsumedCounter", messagesConsumedCounter)
                .attr("markDeletePosition", markDeletePosition)
                .attr("readPosition", readPosition)
                .log("Cursor backlog counters");
        if (isPrecise) {
            return getNumberOfEntriesInBacklog();
        }

        long backlog = ManagedLedgerImpl.ENTRIES_ADDED_COUNTER_UPDATER.get(ledger) - messagesConsumedCounter;
        if (backlog < 0) {
            // In some case the counters get incorrect values, fall back to the precise backlog count
            backlog = getNumberOfEntriesInBacklog();
        }

        return backlog;
    }

    @Override
    public boolean hasBacklog() {
        Position markDeletePosition = this.markDeletePosition;
        Position lastPosition = ledger.getLastPosition();
        if (markDeletePosition == null || markDeletePosition.compareTo(lastPosition) >= 0) {
            return false;
        }

        Position nextPosition = ledger.getNextValidPosition(markDeletePosition);
        if (nextPosition.compareTo(lastPosition) > 0) {
            return false;
        }

        lock.readLock().lock();
        try {
            while (nextPosition.compareTo(lastPosition) <= 0) {
                Range<Position> deletedRange = individualDeletedMessages.rangeContaining(
                        nextPosition.getLedgerId(), nextPosition.getEntryId());
                if (deletedRange == null) {
                    return true;
                }

                Position upperEndpoint = deletedRange.upperEndpoint();
                if (upperEndpoint.compareTo(lastPosition) >= 0) {
                    return false;
                }
                nextPosition = ledger.getNextValidPosition(upperEndpoint);
            }
            return false;
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public boolean hasBacklog(boolean isPrecise) {
        if (isPrecise) {
            return hasBacklog();
        }

        long backlog = ManagedLedgerImpl.ENTRIES_ADDED_COUNTER_UPDATER.get(ledger) - messagesConsumedCounter;
        return backlog >= 0 ? backlog > 0 : hasBacklog();
    }

    public long getNumberOfEntriesInStorage() {
        return ledger.getNumberOfEntries(Range.openClosed(markDeletePosition, ledger.getLastPosition()));
    }

    @Override
    public Position findNewestMatching(Predicate<Entry> condition) throws InterruptedException, ManagedLedgerException {
        return findNewestMatching(FindPositionConstraint.SearchActiveEntries, condition);
    }

    @Override
    public CompletableFuture<ScanOutcome> scan(Optional<Position> position,
                                               Predicate<Entry> condition,
                                               int batchSize, long maxEntries, long timeOutMs) {
        return FutureUtil.supplySafely(() -> {
            ReadGeneration generation = readGeneration;
            Position startPosition = position.orElseGet(
                    () -> ledger.getNextValidPosition(markDeletePosition));
            CompletableFuture<ScanOutcome> future = new CompletableFuture<>();
            OpScan op = new OpScan(this, generation, batchSize, startPosition, condition, new ScanCallback() {
                @Override
                public void scanComplete(Position position, ScanOutcome scanOutcome, Object ctx) {
                    future.complete(scanOutcome);
                }

                @Override
                public void scanFailed(ManagedLedgerException exception,
                                       Optional<Position> failedReadPosition, Object ctx) {
                    future.completeExceptionally(exception);
                }
            }, null, maxEntries, timeOutMs);
            op.find();
            return future;
        });
    }

    @Override
    public Position findNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition)
            throws InterruptedException, ManagedLedgerException {
        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
            Position position = null;
        }

        final Result result = new Result();
        asyncFindNewestMatching(constraint, condition, new FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                result.position = position;
                counter.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                    Object ctx) {
                result.exception = exception;
                counter.countDown();
            }
        }, null);

        counter.await();
        if (result.exception != null) {
            throw result.exception;
        }

        return result.position;
    }

    @Override
    public void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition,
            FindEntryCallback callback, Object ctx) {
        asyncFindNewestMatching(constraint, condition, callback, ctx, false);
    }

    @Override
    public void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition,
            FindEntryCallback callback, Object ctx, boolean isFindFromLedger) {
        asyncFindNewestMatching(constraint, condition, null, null, callback, ctx,
                isFindFromLedger);
    }


    @Override
    public void asyncFindNewestMatching(FindPositionConstraint constraint, Predicate<Entry> condition,
                                        Position start, Position end, FindEntryCallback callback,
                                        Object ctx, boolean isFindFromLedger) {
        Position startPosition;
        switch (constraint) {
            case SearchAllAvailableEntries ->
                    startPosition = start == null ? getFirstPosition() : start;
            case SearchActiveEntries -> {
                if (start == null) {
                    startPosition = ledger.getNextValidPosition(markDeletePosition);
                } else {
                    startPosition = start;
                    startPosition = startPosition.compareTo(markDeletePosition) <= 0
                            ? ledger.getNextValidPosition(startPosition) : startPosition;
                }
            }
            default -> {
                callback.findEntryFailed(
                        new ManagedLedgerException("Unknown position constraint"), Optional.empty(), ctx);
                return;
            }
        }
        // A reopened, empty terminated ledger has no first data ledger.
        if (startPosition == null) {
            callback.findEntryComplete(null, ctx);
            return;
        }
        Position endPosition = OpFindNewest.getSearchEnd(ledger, end);
        if (startPosition.compareTo(endPosition) > 0) {
            callback.findEntryComplete(null, ctx);
            return;
        }
        long count = ledger.getNumberOfEntries(Range.closed(startPosition, endPosition));
        if (count <= 0) {
            callback.findEntryComplete(null, ctx);
            return;
        }
        new OpFindNewest(ledger, isFindFromLedger ? null : this, startPosition, endPosition,
                condition, count - 1, callback, ctx).find();
    }

    @Override
    public void setActive() {
        // An overlapping deactivation may follow this already satisfied request.
        if (isActive) {
            return;
        }
        synchronized (activityLock) {
            if (!isActive && !alwaysInactive) {
                ledger.activateCursor(this);
                isActive = true;
            }
        }
    }

    @Override
    public boolean isActive() {
        return isActive;
    }

    @Override
    public void setInactive() {
        // An overlapping activation may follow this already satisfied request.
        if (!isActive) {
            return;
        }
        synchronized (activityLock) {
            if (isActive) {
                ledger.deactivateCursor(this);
                isActive = false;
            }
        }
    }

    @Override
    public void setAlwaysInactive() {
        synchronized (activityLock) {
            setInactive();
            this.alwaysInactive = true;
        }
    }

    @Override
    public Position getFirstPosition() {
        Map.Entry<Long, LedgerInfo> firstLedger = ledger.getLedgersInfo().firstEntry();
        return firstLedger == null ? null : PositionFactory.create(firstLedger.getKey(), 0);
    }

    protected void internalResetCursor(Position proposedReadPosition,
                                       AsyncCallbacks.ResetCursorCallback callback) {
        final Position newReadPosition;
        if (proposedReadPosition.equals(PositionFactory.EARLIEST)) {
            newReadPosition = ledger.getFirstPosition();
        } else if (proposedReadPosition.equals(PositionFactory.LATEST)) {
            newReadPosition = ledger.getNextValidPosition(ledger.getLastPosition());
        } else {
            newReadPosition = proposedReadPosition;
        }

        log.info()
                .attr("oldReadPosition", readPosition)
                .attr("newReadPosition", newReadPosition)
                .log("Initiate reset readPosition");

        ResetAckStateSnapshot snapshot = tryBeginReset(newReadPosition);
        if (snapshot == null) {
            callback.resetFailed(new ManagedLedgerException.ConcurrentFindCursorPositionException(
                    "reset already in progress"), newReadPosition);
            return;
        }

        final boolean compaction = isCompactionCursor();
        final Position newMarkDeletePosition;
        if (compaction) {
            newMarkDeletePosition = markDeletePosition;
        } else {
            Position previousPosition = ledger.getPreviousPosition(newReadPosition);
            if (proposedReadPosition.equals(PositionFactory.LATEST) && isDurable()
                    && previousPosition.getLedgerId() >= 0 && previousPosition.getEntryId() == -1) {
                // Resetting to latest skips the retained stream just like advancing past a consumed ledger.
                // Keep the boundary marker so compacted readers do not replay old compacted values.
                previousPosition = new ImmutablePositionImpl(previousPosition.getLedgerId(), -1, true);
            }
            newMarkDeletePosition = previousPosition;
        }

        Runnable alignAcknowledgeStatusAfterPersisted = () -> {
            // Correct the variable "messagesConsumedCounter".
            // BTW, no need to change "messagesConsumedCounter" if new "markDeletePosition" is the same as the
            // old one.
            int compareRes = ledger.comparePositions(markDeletePosition, newMarkDeletePosition);
            if (compareRes > 0) {
                MSG_CONSUMED_COUNTER_UPDATER.addAndGet(cursorImpl(), -getNumberOfEntries(
                        Range.openClosed(newMarkDeletePosition, markDeletePosition)));
            } else if (compareRes < 0) {
                lastMarkDeleteAdvancedAt = clock.millis();
                long entries = getNumberOfEntries(Range.openClosed(markDeletePosition, newMarkDeletePosition));
                MSG_CONSUMED_COUNTER_UPDATER.addAndGet(ManagedCursorImpl.this, entries);
            }
            individualDeletedMessages.removeAtMost(newMarkDeletePosition.getLedgerId(),
                    newMarkDeletePosition.getEntryId());

            // Reset discards individual ACKs beyond the new mark-delete position, so undo their consumed count.
            MutableLong ackedEntriesAfterMdPosition = new MutableLong();
            // PositionRangeSet emits open-closed ranges within a single ledger. Count from their bounds instead
            // of visiting every entry while holding the cursor write lock.
            individualDeletedMessages.forEachRawRange((lowerLedgerId, lowerEntryId, upperLedgerId, upperEntryId) -> {
                ackedEntriesAfterMdPosition.add(upperEntryId - lowerEntryId);
                return true;
            });
            MSG_CONSUMED_COUNTER_UPDATER.addAndGet(ManagedCursorImpl.this,
                    -ackedEntriesAfterMdPosition.get().longValue());
            reusablePositionInfo = snapshot.positionInfo;
            individualDeletedMessages.clear();
            if (batchDeletedIndexes != null) {
                batchDeletedIndexes.clear();
                batchDeletedIndexes.putAll(snapshot.batchDeletedIndexes);
            }
            // Lock-free batch lookups must not see a rewound mark with the old covered indexes.
            flushRollover = null;
            markDeletePosition = newMarkDeletePosition;
            resetGeneration = new AckGeneration();
            lastMarkDeleteEntry = new MarkDeleteEntry(newMarkDeletePosition, getProperties(), null, null);

            Position oldReadPosition = readPosition;
            if (oldReadPosition.compareTo(newReadPosition) >= 0) {
                log.info()
                        .attr("readPosition", newReadPosition)
                        .attr("oldReadPosition", oldReadPosition)
                        .log("Reset readPosition to before current readPosition");
            } else {
                log.info()
                        .attr("readPosition", newReadPosition)
                        .attr("oldReadPosition", oldReadPosition)
                        .log("Reset readPosition to, skipping from current readPosition");
            }
            snapshot.displaced = reposition(newReadPosition);
            persistentMarkDeletePosition = newMarkDeletePosition;
        };

        // Leave the previous checkpoint intact until the reset succeeds. A null map preserves
        // the position properties, including the replicated-subscription flag.
        MarkDeleteCallback resetCallback = new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                if (compaction) {
                    // Compaction seeks without replacing the subscription's ACK state.
                    lock.writeLock().lock();
                    try {
                        snapshot.displaced = reposition(newReadPosition);
                    } finally {
                        lock.writeLock().unlock();
                    }
                }
                notifyReadPositionUpdated(newReadPosition);
                finishReset(snapshot);
                updateLastActive();
                completeDisplacedWait(snapshot.displaced);
                callback.resetComplete(newReadPosition);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                finishReset(snapshot);
                callback.resetFailed(new ManagedLedgerException.InvalidCursorPositionException(
                        "unable to persist readPosition for cursor reset " + newReadPosition), newReadPosition);
            }
        };
        if (compaction && !isDurable()) {
            // There is no checkpoint to persist. Only the seek above should displace the waiting read.
            resetCallback.markDeleteComplete(null);
        } else {
            internalAsyncMarkDelete(newMarkDeletePosition, null, resetCallback, null,
                    alignAcknowledgeStatusAfterPersisted);
        }
    }

    private @Nullable ResetAckStateSnapshot tryBeginReset(Position newReadPosition) {
        synchronized (pendingMarkDeleteOps) {
            if (activeReset != null) {
                return null;
            }
            BitSet batchAckSet = batchDeletedIndexes == null ? null
                    : AckSetStateUtil.maybeGetAckSetState(newReadPosition).map(AckSetState::getAckSet)
                            .map(BitSet::valueOf).orElse(null);
            activeReset = new ResetAckStateSnapshot(batchAckSet == null ? Collections.emptyMap()
                    : Collections.singletonMap(
                            PositionFactory.create(newReadPosition.getLedgerId(), newReadPosition.getEntryId()),
                            batchAckSet));
            return activeReset;
        }
    }

    private void finishReset(ResetAckStateSnapshot snapshot) {
        List<MarkDeleteEntry> covered;
        Runnable afterUnlock = null;
        synchronized (pendingMarkDeleteOps) {
            if (activeReset != snapshot) {
                log.error().log("Expected the submitted reset to still be active");
                return;
            }
            activeReset = null;
            covered = removeCoveredMarkDeletes();
            if (PENDING_READ_OPS_UPDATER.get(this) == 0) {
                afterUnlock = resumePendingMarkDeletes();
            }
        }
        notifyMarkDeleteCallbacks(covered, null);
        if (afterUnlock != null) {
            afterUnlock.run();
        }
    }

    @Override
    public void asyncResetCursor(Position newPos, boolean forceReset, AsyncCallbacks.ResetCursorCallback callback) {
        final Position newPosition = newPos;

        // order trim and reset operations on a ledger
        Runnable reset = () -> {
            Position actualPosition = newPosition;

            if (!ledger.isValidPosition(actualPosition)
                    && !actualPosition.equals(PositionFactory.EARLIEST)
                    && !actualPosition.equals(PositionFactory.LATEST)
                    && !forceReset) {
                actualPosition = ledger.getNextValidPosition(actualPosition);

                if (actualPosition == null) {
                    // next valid position would only return null when newPos
                    // is larger than all available positions, then it's latest in effect.
                    actualPosition = PositionFactory.LATEST;
                }
            }

            internalResetCursor(actualPosition, callback);
        };
        try {
            ledger.getExecutor().execute(reset);
        } catch (RejectedExecutionException rejected) {
            callback.resetFailed(getManagedLedgerException(rejected), newPos);
        }
    }

    @Override
    public void resetCursor(Position newPos) throws ManagedLedgerException, InterruptedException {
        class Result {
            ManagedLedgerException exception = null;
        }

        final Result result = new Result();
        final CountDownLatch counter = new CountDownLatch(1);

        asyncResetCursor(newPos, false, new AsyncCallbacks.ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                counter.countDown();
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();

            }
        });

        if (!counter.await(ManagedLedgerImpl.AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            if (result.exception != null) {
                log.warn()
                        .attr("position", newPos)
                        .attr("error", result.exception)
                        .log("Reset cursor timed out");
            }
            throw new ManagedLedgerException("Timeout during reset cursor");
        }

        if (result.exception != null) {
            throw result.exception;
        }
    }

    @Override
    public List<Entry> replayEntries(Set<? extends Position> positions)
            throws InterruptedException, ManagedLedgerException {
        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
            List<Entry> entries = null;
        }

        final Result result = new Result();

        asyncReplayEntries(positions, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                result.entries = entries;
                counter.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }

        }, null);

        counter.await();

        if (result.exception != null) {
            throw result.exception;
        }

        return result.entries;
    }

    /**
     * Async replays given positions: a. before reading it filters out already-acked messages b. reads remaining entries
     * async and gives it to given ReadEntriesCallback c. returns all already-acked messages which are not replayed so,
     * those messages can be removed by caller(Dispatcher)'s replay-list and it won't try to replay it again
     *
     */
    @Override
    public Set<? extends Position> asyncReplayEntries(final Set<? extends Position> positions,
            ReadEntriesCallback callback, Object ctx) {
        return asyncReplayEntries(positions, callback, ctx, false);
    }

    @Override
    public Set<? extends Position> asyncReplayEntries(Set<? extends Position> positions,
            ReadEntriesCallback callback, Object ctx, boolean sortEntries) {
        return asyncReplayEntriesIfCurrent(readGeneration, positions, callback, ctx, sortEntries);
    }

    /** Replay may run alongside a normal read, but may never advance a later generation. */
    public Set<? extends Position> asyncReplayEntriesIfCurrent(Object generation, Set<? extends Position> positions,
            ReadEntriesCallback callback, Object ctx, boolean sortEntries) {
        List<Entry> entries = Lists.newArrayListWithExpectedSize(positions.size());
        if (positions.isEmpty() || !isCurrentRead(generation)) {
            callback.readEntriesComplete(entries, ctx);
            return Collections.emptySet();
        }

        // filters out messages which are already acknowledged
        Set<Position> alreadyAcknowledgedPositions = new HashSet<>();
        lock.readLock().lock();
        try {
            positions.stream().filter(this::internalIsMessageDeleted).forEach(alreadyAcknowledgedPositions::add);
        } finally {
            lock.readLock().unlock();
        }

        final int totalValidPositions = positions.size() - alreadyAcknowledgedPositions.size();
        if (totalValidPositions == 0) {
            // Every position was already acknowledged: the aggregate counts the valid positions, so
            // without completing here the caller would wait forever.
            callback.readEntriesComplete(entries, ctx);
            return alreadyAcknowledgedPositions;
        }
        ReadEntryCallback cb = new ReadEntryCallback() {
            private int pendingCallbacks = totalValidPositions;
            private ManagedLedgerException failure;

            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                finish(entry, null);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException mle, Object ctx) {
                finish(null, mle);
            }

            private void finish(Entry entry, ManagedLedgerException error) {
                final boolean firstFailure;
                final ManagedLedgerException replayFailure;
                synchronized (this) {
                    firstFailure = error != null && failure == null;
                    if (firstFailure) {
                        failure = error;
                    }
                    replayFailure = failure;
                    if (replayFailure == null) {
                        entries.add(entry);
                        if (--pendingCallbacks != 0) {
                            return;
                        }
                    }
                }
                if (replayFailure != null) {
                    // A queued read may need the permits held by these entries. The first failure owns
                    // the buffered entries, and later successes discard their own entry immediately.
                    if (firstFailure) {
                        EntryImpl.releaseDiscarded(entries);
                        entries.clear();
                    } else if (entry != null) {
                        EntryImpl.releaseDiscarded(entry);
                    }
                    // Releasing a permit can run another callback inline. Count this one only after release.
                    synchronized (this) {
                        if (--pendingCallbacks != 0) {
                            return;
                        }
                    }
                    callback.readEntriesFailed(replayFailure, ctx);
                    return;
                }
                if (sortEntries) {
                    entries.sort(ENTRY_COMPARATOR);
                }
                if (!isCurrentRead(generation)) {
                    EntryImpl.releaseDiscarded(entries);
                    entries.clear();
                }
                callback.readEntriesComplete(entries, ctx);
            }

            @Override
            public String toString() {
                return String.format("Cursor [%s] async replay entries", ManagedCursorImpl.this);
            }
        };

        List<Position> validPositions = new ArrayList<>(totalValidPositions);
        try {
            positions.stream().filter(position -> !alreadyAcknowledgedPositions.contains(position))
                    .forEach(p -> {
                        Position current = readPosition;
                        if (p.compareTo(current) == 0) {
                            Position next = p.getNext();
                            boolean advanced;
                            lock.writeLock().lock();
                            try {
                                advanced = isCurrentRead(generation)
                                        && READ_POSITION_UPDATER.compareAndSet(this, current, next);
                            } finally {
                                lock.writeLock().unlock();
                            }
                            if (advanced) {
                                notifyReadPositionUpdated(next);
                            }
                        }
                        validPositions.add(p);
                    });
        } catch (Throwable t) {
            // No read was issued yet: fail every valid position through the aggregate, or it would
            // never complete
            ManagedLedgerException replayException = ManagedLedgerException.getManagedLedgerException(t);
            positions.stream().filter(position -> !alreadyAcknowledgedPositions.contains(position))
                    .forEach(p -> cb.readEntryFailed(replayException, ctx));
            return alreadyAcknowledgedPositions;
        }
        if (!isCurrentRead(generation)) {
            callback.readEntriesComplete(entries, ctx);
            return Collections.emptySet();
        }
        readReplayPositions(validPositions, cb, ctx);

        return alreadyAcknowledgedPositions;
    }

    // Replay positions at most this many entries apart are read with one storage read of the range between them, when
    // the entries in between take at most REPLAY_RANGE_MAX_GAP_BYTES
    static final int REPLAY_RANGE_MAX_GAP = 8;
    // the most bytes of the entries in between two replay positions that a range read takes, by the managed ledger's
    // average entry size: a producer batch of the default 128 KiB at most, with its headers, so that large entries
    // aren't read in vain
    static final long REPLAY_RANGE_MAX_GAP_BYTES = 192 * 1024;
    // the most entries that one range read of replay positions takes
    static final int REPLAY_RANGE_MAX_ENTRIES = 256;
    // The expected read count that the entries a replay reads from storage are cached with: 0, so that they're cached
    // with a read count handler, which an increment, as when the dispatcher adds an entry to the replay queue again,
    // reaches, and are evicted first otherwise. A wanted entry at 0 gets an expected read for the replay itself, see
    // expectReplayRead
    static final int REPLAYED_ENTRY_EXPECTED_READ_COUNT = 0;
    // the most bytes that one range read of replay positions takes, by the managed ledger's average entry size, so
    // that large entries in between aren't read in bulk; it can't tell entries of very different sizes apart
    static final long REPLAY_RANGE_MAX_BYTES = 1024 * 1024;

    /**
     * Reads the replay positions. The positions whose entries are cached are read one at a time, from the cache: the
     * entries in between them may not be cached, since the cache drops an entry once the cursors that read it have,
     * and a range read would wait for those to be read from storage. The other positions are grouped into runs of
     * positions close to each other in a ledger, by {@link #replayRuns}, and each run is read with one read of the
     * range from its first position to its last, which releases the entries in between without counting them as
     * read; a position that is a run of its own is read alone. A dispatcher's replay positions are often close: a
     * consumer's pending entries, or the entries of the keys of a consumer that had no permits.
     *
     * <p>The entries read from storage are cached with an expected read count of
     * {@link #REPLAYED_ENTRY_EXPECTED_READ_COUNT}, the entries in between too, and a wanted entry without expected
     * reads gets one for the replay, so that the dispatcher's increment, when it adds the entry to the replay queue
     * again, keeps it cached. Each wanted entry, or its failure, reaches the callback as a single-entry read's would.
     */
    /**
     * Issues the replay's reads, cached ones first and the rest from storage in runs. The pending set
     * assumes a read is issued as soon as its issuer returns normally: an issuer that fails after
     * submitting the read must report the failure itself rather than throwing, or the position will be
     * failed twice and the aggregate callback's count will be wrong.
     */
    private void readReplayPositions(List<Position> replayPositions, ReadEntryCallback cb, Object ctx) {
        ReadEntryCallback singleReadCallback = new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object readCtx) {
                expectReplayRead(entry);
                cb.readEntryComplete(entry, readCtx);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object readCtx) {
                cb.readEntryFailed(exception, readCtx);
            }
        };
        // The positions whose read was not issued yet: on a failure to issue the reads, they are
        // failed through the callback so the aggregate - which counts every position - completes.
        Set<Position> pending = new HashSet<>(replayPositions);
        try {
            // the positions to read from storage
            List<Position> positions = new ArrayList<>(replayPositions.size());
            for (Position position : replayPositions) {
                if (!pending.contains(position)) {
                    continue;
                }
                if (ledger.entryCache.hasEntry(position)) {
                    ledger.asyncReadEntry(position, REPLAYED_ENTRY_EXPECTED_READ_COUNT, singleReadCallback, ctx);
                    pending.remove(position);
                } else {
                    positions.add(position);
                }
            }
            if (positions.isEmpty()) {
                // the cache had every position
                return;
            }
            positions.sort(null);
            long averageEntrySize =
                    Math.max(1, ledger.getTotalSize() / Math.max(1, ledger.getNumberOfEntries()));
            // A range read holds its permits on the inflight reads limiter until its wanted entries are released,
            // which the callback may keep until the replay's other reads complete. So that the replay's reads can
            // take their permits together whenever the wanted entries' own reads could, the entries in between
            // take at most the limiter's bytes that the wanted entries leave, by the per-ledger entry size
            // estimates that the limiter acquires the permits with. Without an estimate for a ledger, the replay
            // takes no entries in between.
            long maxReadsInFlightSize = ledger.getFactory().getConfig().getManagedLedgerMaxReadsInFlightSize();
            long maxGapBytes = Long.MAX_VALUE;
            if (maxReadsInFlightSize > 0) {
                maxGapBytes = maxReadsInFlightSize;
                for (Position position : replayPositions) {
                    long estimatedEntrySize = ledger.getEstimatedReadEntrySize(position.getLedgerId());
                    maxGapBytes = estimatedEntrySize < 0 ? 0 : Math.max(0, maxGapBytes - estimatedEntrySize);
                }
            }
            for (List<Position> run : replayRuns(positions, averageEntrySize, ledger::getEstimatedReadEntrySize,
                    maxGapBytes)) {
                if (run.size() == 1) {
                    ledger.asyncReadEntry(run.get(0), REPLAYED_ENTRY_EXPECTED_READ_COUNT, singleReadCallback, ctx);
                } else {
                    readReplayRange(run, cb, ctx);
                }
                pending.removeAll(run);
            }
        } catch (Throwable t) {
            log.warn().exception(t).log("Failed to issue the reads of a replay");
            ManagedLedgerException exception = ManagedLedgerException.getManagedLedgerException(t);
            for (Position position : pending) {
                try {
                    cb.readEntryFailed(exception, ctx);
                } catch (Throwable notifyFailure) {
                    // Notify the remaining positions even if one notification throws, or the aggregate
                    // would never complete
                    log.warn().attr("position", position).exception(notifyFailure)
                            .log("Failed to deliver a replay read failure");
                }
            }
        }
    }

    /**
     * The runs of the sorted positions that one range read each takes: positions in a ledger at most
     * {@link #REPLAY_RANGE_MAX_GAP} entries apart, whose entries in between take at most
     * {@link #REPLAY_RANGE_MAX_GAP_BYTES}, spanning at most {@link #REPLAY_RANGE_MAX_ENTRIES} entries and
     * {@link #REPLAY_RANGE_MAX_BYTES}, by the average entry size. The entries in between that the runs take in all
     * take at most {@code maxGapBytes} by the {@code estimatedEntrySize} of their ledger; a negative estimate allows
     * no entries in between in that ledger. A position can be a run of its own.
     */
    @VisibleForTesting
    static List<List<Position>> replayRuns(List<Position> positions, long averageEntrySize,
                                           LongUnaryOperator estimatedEntrySize, long maxGapBytes) {
        long maxEntries = Math.min(REPLAY_RANGE_MAX_ENTRIES, REPLAY_RANGE_MAX_BYTES / averageEntrySize);
        long maxGap = Math.min(REPLAY_RANGE_MAX_GAP, 1 + REPLAY_RANGE_MAX_GAP_BYTES / averageEntrySize);
        List<List<Position>> runs = new ArrayList<>();
        long gapBytes = 0;
        int start = 0;
        while (start < positions.size()) {
            Position first = positions.get(start);
            long entrySize = estimatedEntrySize.applyAsLong(first.getLedgerId());
            int end = start + 1;
            while (end < positions.size()) {
                Position next = positions.get(end);
                Position previous = positions.get(end - 1);
                long entriesInBetween = next.getEntryId() - previous.getEntryId() - 1;
                if (next.getLedgerId() != first.getLedgerId()
                        || next.getEntryId() - previous.getEntryId() > maxGap
                        || next.getEntryId() - first.getEntryId() >= maxEntries
                        || entriesInBetween > 0
                        && (entrySize < 0 || entriesInBetween * entrySize > maxGapBytes - gapBytes)) {
                    break;
                }
                gapBytes += entriesInBetween * Math.max(0, entrySize);
                end++;
            }
            runs.add(positions.subList(start, end));
            start = end;
        }
        return runs;
    }

    /**
     * Gives a replayed entry without expected reads, as one that the replay read from storage, an expected read for
     * the replay itself, which the dispatcher's release of the entry completes. An entry that has expected reads
     * already has the replay's: the dispatcher incremented its count when it added the position to the replay queue.
     */
    private static void expectReplayRead(Entry entry) {
        EntryReadCountHandler readCountHandler = entry.getReadCountHandler();
        if (readCountHandler != null && readCountHandler.getExpectedReadCount() < 1) {
            readCountHandler.incrementExpectedReadCount();
        }
    }

    private void readReplayRange(List<Position> wanted, ReadEntryCallback cb, Object ctx) {
        long ledgerId = wanted.get(0).getLedgerId();
        long firstEntry = wanted.get(0).getEntryId();
        long lastEntry = wanted.get(wanted.size() - 1).getEntryId();
        LongOpenHashSet wantedEntries = new LongOpenHashSet(wanted.size());
        wanted.forEach(position -> wantedEntries.add(position.getEntryId()));
        ReadEntriesCallback rangeCallback = new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object readCtx) {
                for (Entry entry : entries) {
                    if (entry == null) {
                        // a slot the range read didn't fill, as when its entry never arrived from storage: a wanted
                        // position of it stays in wantedEntries and fails below as its own read would
                        log.warn().attr("ledgerId", ledgerId).attr("firstEntry", firstEntry)
                                .attr("lastEntry", lastEntry).log("Replay range read delivered a null slot");
                        continue;
                    }
                    if (wantedEntries.remove(entry.getEntryId())) {
                        expectReplayRead(entry);
                        cb.readEntryComplete(entry, ctx);
                    } else {
                        // an entry in between, which this cursor doesn't read: releasing it doesn't count as a read,
                        // so that one that the cache had keeps the expected reads of the cursors that will read it,
                        // and one read from storage stays cached without expected reads
                        if (entry instanceof EntryImpl entryImpl) {
                            entryImpl.setDecreaseReadCountOnRelease(false);
                        }
                        entry.release();
                    }
                }
                // a wanted entry that the read didn't return fails as its own read would
                for (int i = 0; i < wantedEntries.size(); i++) {
                    cb.readEntryFailed(new ManagedLedgerException("Entry not found in the replay read of ledger "
                            + ledgerId + " entries " + firstEntry + " to " + lastEntry), ctx);
                }
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object readCtx) {
                for (int i = 0; i < wantedEntries.size(); i++) {
                    cb.readEntryFailed(exception, ctx);
                }
            }
        };
        ledger.asyncReadEntries(ledgerId, firstEntry, lastEntry, wanted.size(), REPLAYED_ENTRY_EXPECTED_READ_COUNT,
                rangeCallback, ctx);
    }

    protected long getNumberOfEntries(Range<Position> range) {
        long allEntries = ledger.getNumberOfEntries(range);
        Position lower = range.lowerEndpoint();
        if (isTrimmedCompactedPosition(lower)) {
            if (allEntries == 0) {
                return 0;
            }
            // Retain old acknowledgments for redelivery filtering without counting them against retained entries.
            Position firstRetained = ledger.getFirstPosition();
            if (firstRetained != null && firstRetained.compareTo(lower) > 0) {
                lower = firstRetained;
            }
        }

        log.debug().attr("range", range).attr("allEntries", allEntries).log("getNumberOfEntries");

        long deletedEntriesCount = 0;

        lock.readLock().lock();
        try {
            deletedEntriesCount = individualDeletedMessages.cardinality(
                    lower.getLedgerId(), lower.getEntryId(),
                    range.upperEndpoint().getLedgerId(), range.upperEndpoint().getEntryId());
        } finally {
            lock.readLock().unlock();
        }

        log.debug()
                .attr("entries", allEntries - deletedEntriesCount)
                .attr("deletedEntries", deletedEntriesCount)
                .log("Found entries");
        return allEntries - deletedEntriesCount;

    }

    @Override
    public void markDelete(Position position) throws InterruptedException, ManagedLedgerException {
        markDelete(position, Collections.emptyMap());
    }

    @Override
    public void markDelete(Position position, Map<String, Long> properties)
            throws InterruptedException, ManagedLedgerException {
        requireNonNull(position);

        class Result {
            ManagedLedgerException exception = null;
        }

        final Result result = new Result();
        final CountDownLatch counter = new CountDownLatch(1);

        asyncMarkDelete(position, properties, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                counter.countDown();
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }
        }, null);

        if (!counter.await(ManagedLedgerImpl.AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during mark-delete operation");
        }

        if (result.exception != null) {
            throw result.exception;
        }
    }

    @Override
    public void clearBacklog() throws InterruptedException, ManagedLedgerException {
        class Result {
            ManagedLedgerException exception = null;
        }

        final Result result = new Result();
        final CountDownLatch counter = new CountDownLatch(1);

        asyncClearBacklog(new ClearBacklogCallback() {
            @Override
            public void clearBacklogComplete(Object ctx) {
                counter.countDown();
            }

            @Override
            public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }
        }, null);

        if (!counter.await(ManagedLedgerImpl.AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during clear backlog operation");
        }

        if (result.exception != null) {
            throw result.exception;
        }
    }

    @Override
    public void asyncClearBacklog(final ClearBacklogCallback callback, Object ctx) {
        asyncMarkDelete(ledger.getLastPosition(), null, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                callback.clearBacklogComplete(ctx);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                if (exception.getCause() instanceof IllegalArgumentException) {
                    // There could be a race condition between calling clear backlog and other mark delete operations.
                    // If we get an exception it means the backlog was already cleared in the meantime.
                    callback.clearBacklogComplete(ctx);
                } else {
                    callback.clearBacklogFailed(exception, ctx);
                }
            }
        }, ctx);
    }

    @Override
    public void skipEntries(int numEntriesToSkip, IndividualDeletedEntries deletedEntries)
            throws InterruptedException, ManagedLedgerException {
        class Result {
            ManagedLedgerException exception = null;
        }

        final Result result = new Result();
        final CountDownLatch counter = new CountDownLatch(1);

        asyncSkipEntries(numEntriesToSkip, deletedEntries, new SkipEntriesCallback() {
            @Override
            public void skipEntriesComplete(Object ctx) {
                counter.countDown();
            }

            @Override
            public void skipEntriesFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }
        }, null);

        if (!counter.await(ManagedLedgerImpl.AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during skip messages operation");
        }

        if (result.exception != null) {
            throw result.exception;
        }
    }

    @Override
    public void asyncSkipEntries(int numEntriesToSkip, IndividualDeletedEntries deletedEntries,
            final SkipEntriesCallback callback, Object ctx) {
        log.info().attr("numEntriesToSkip", numEntriesToSkip).log("Skipping entries");
        Position positionAfterN;
        lock.readLock().lock();
        try {
            positionAfterN = getPositionAfterMarkDelete(markDeletePosition, numEntriesToSkip, deletedEntries);
        } finally {
            lock.readLock().unlock();
        }

        asyncMarkDelete(positionAfterN, null, new MarkDeleteCallback() {
                    @Override
                    public void markDeleteComplete(Object ctx) {
                        callback.skipEntriesComplete(ctx);
                    }

                    @Override
                    public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                        if (exception.getCause() instanceof IllegalArgumentException) {
                            // There could be a race condition between calling clear backlog and other mark delete
                            // operations.
                            // If we get an exception it means the backlog was already cleared in the meantime.
                            callback.skipEntriesComplete(ctx);
                        } else {
                            log.error()
                                    .attr("numEntriesToSkip", numEntriesToSkip)
                                    .exception(exception)
                                    .log("Skip entries failed");
                            callback.skipEntriesFailed(exception, ctx);
                        }
                    }
                }, ctx);
    }

    // required in getNumIndividualDeletedEntriesToSkip method
    // since individualDeletedMessages.forEach accepts a lambda and ordinary local variables
    // defined before the lambda cannot be mutated
    private static class InvidualDeletedMessagesHandlingState {
        long totalEntriesToSkip = 0L;
        long deletedMessages = 0L;
        Position startPosition;
        Position endPosition;

        InvidualDeletedMessagesHandlingState(Position startPosition) {
            this.startPosition = startPosition;
        }
    }

    /**
     * Returns the position that is {@code n} entries after {@code markDeletePosition}. With
     * {@link IndividualDeletedEntries#Exclude}, the individually deleted entries are not counted.
     *
     * <p>The caller must hold the read lock and pass the mark-delete position it read under that lock, so that the
     * mark-delete position and the individually deleted ranges come from the same cursor state. Otherwise an
     * acknowledgment that moves the mark-delete position over deleted ranges in between could make the result
     * skip entries that were never acknowledged.
     */
    private Position getPositionAfterMarkDelete(Position markDeletePosition, long n,
            IndividualDeletedEntries deletedEntries) {
        long numDeletedEntries = deletedEntries == IndividualDeletedEntries.Exclude
                ? getNumIndividualDeletedEntriesToSkip(markDeletePosition, n) : 0;
        return ledger.getPositionAfterN(markDeletePosition, n + numDeletedEntries, PositionBound.startExcluded);
    }

    // The caller must hold the read lock that markDeletePosition was read under; acquiring it here again is only
    // reentrant and doesn't by itself make markDeletePosition consistent with individualDeletedMessages.
    long getNumIndividualDeletedEntriesToSkip(Position markDeletePosition, long numEntries) {
        lock.readLock().lock();
        try {
            InvidualDeletedMessagesHandlingState state = new InvidualDeletedMessagesHandlingState(markDeletePosition);
            individualDeletedMessages.forEach((r) -> {
                try {
                    state.endPosition = r.lowerEndpoint();
                    if (state.startPosition.compareTo(state.endPosition) <= 0) {
                        Range<Position> range = Range.openClosed(state.startPosition, state.endPosition);
                        long entries = ledger.getNumberOfEntries(range);
                        if (state.totalEntriesToSkip + entries >= numEntries) {
                            // do not process further
                            return false;
                        }
                        state.totalEntriesToSkip += entries;
                        state.deletedMessages += ledger.getNumberOfEntries(r);
                        state.startPosition = r.upperEndpoint();
                    } else {
                        log.debug()
                                .attr("markDeletePosition", markDeletePosition)
                                .attr("lowerEndpoint", r.lowerEndpoint())
                                .log("Delete position moved ahead without clearing deleted messages");
                    }
                    return true;
                } finally {
                    if (r.lowerEndpoint() instanceof PositionRecyclable) {
                        ((PositionRecyclable) r.lowerEndpoint()).recycle();
                    }
                }
            }, recyclePositionRangeConverter);
            return state.deletedMessages;
        } finally {
            lock.readLock().unlock();
        }
    }

    boolean hasMoreEntries(Position position) {
        Position lastPositionInLedger = ledger.getLastPosition();
        if (position.compareTo(lastPositionInLedger) <= 0) {
            return getNumberOfEntries(Range.closed(position, lastPositionInLedger)) > 0;
        }
        return false;
    }

    void initializeCursorPosition(Pair<Position, Long> lastPositionCounter) {
        readPosition = ledger.getNextValidPosition(lastPositionCounter.getLeft());
        ledger.onCursorReadPositionUpdated(this, readPosition);
        markDeletePosition = lastPositionCounter.getLeft();
        lastMarkDeleteEntry = new MarkDeleteEntry(markDeletePosition, getProperties(), null, null);
        persistentMarkDeletePosition = null;
        inProgressMarkDeletePersistPosition = null;

        // Initialize the counter such that the difference between the messages written on the ML and the
        // messagesConsumed is 0, to ensure the initial backlog count is 0.
        messagesConsumedCounter = lastPositionCounter.getRight();
    }

    /**
     *
     * @param newMarkDeletePosition
     *            the new acknowledged position
     * @return the previous acknowledged position
     */
    Position setAcknowledgedPosition(Position newMarkDeletePosition) {
        if (newMarkDeletePosition.compareTo(markDeletePosition) < 0) {
            throw new MarkDeletingMarkedPosition(
                    "Mark deleting an already mark-deleted position. Current mark-delete: " + markDeletePosition
                            + " -- attempted mark delete: " + newMarkDeletePosition);
        }

        Position oldMarkDeletePosition = markDeletePosition;

        if (!newMarkDeletePosition.equals(oldMarkDeletePosition)) {
            long skippedEntries = 0;
            if (newMarkDeletePosition.getLedgerId() == oldMarkDeletePosition.getLedgerId()
                    && newMarkDeletePosition.getEntryId() == oldMarkDeletePosition.getEntryId() + 1) {
                // Mark-deleting the position next to current one
                skippedEntries = individualDeletedMessages.contains(newMarkDeletePosition.getLedgerId(),
                        newMarkDeletePosition.getEntryId()) ? 0 : 1;
            } else {
                skippedEntries = getNumberOfEntries(Range.openClosed(oldMarkDeletePosition, newMarkDeletePosition));
            }

            Position positionAfterNewMarkDelete = ledger.getNextValidPosition(newMarkDeletePosition);
            // sometime ranges are connected but belongs to different ledgers so, they are placed sequentially
            // eg: (2:10..3:15] can be returned as (2:10..2:15],[3:0..3:15]. So, try to iterate over connected range and
            // found the last non-connected range which gives new markDeletePosition
            while (positionAfterNewMarkDelete.compareTo(ledger.lastConfirmedEntry) <= 0
                    && !isTrimmedCompactedPosition(newMarkDeletePosition)) {
                if (individualDeletedMessages.contains(positionAfterNewMarkDelete.getLedgerId(),
                        positionAfterNewMarkDelete.getEntryId())) {
                    Range<Position> rangeToBeMarkDeleted = individualDeletedMessages.rangeContaining(
                            positionAfterNewMarkDelete.getLedgerId(), positionAfterNewMarkDelete.getEntryId());
                    newMarkDeletePosition = rangeToBeMarkDeleted.upperEndpoint();
                    positionAfterNewMarkDelete = ledger.getNextValidPosition(newMarkDeletePosition);
                    // check if next valid position is also deleted and part of the deleted-range
                    continue;
                }
                break;
            }

            log.debug()
                    .attr("oldMarkDeletePosition", oldMarkDeletePosition)
                    .attr("markDeletePosition", newMarkDeletePosition)
                    .attr("skippedEntries", skippedEntries)
                    .log("Moved ack position");
            lastMarkDeleteAdvancedAt = clock.millis();
            MSG_CONSUMED_COUNTER_UPDATER.addAndGet(this, skippedEntries);
            // Keep the distinction on the immutable checkpoint itself, including queued and throttled writes.
            if (newMarkDeletePosition.getEntryId() == -1 && isDurable()
                    && (oldMarkDeletePosition.getEntryId() >= 0 || oldMarkDeletePosition.isAcknowledgedLedgerBoundary()
                    || skippedEntries > 0)) {
                newMarkDeletePosition = new ImmutablePositionImpl(newMarkDeletePosition.getLedgerId(), -1, true);
            }
        } else if (oldMarkDeletePosition.isAcknowledgedLedgerBoundary()) {
            newMarkDeletePosition = oldMarkDeletePosition;
        }

        if (batchDeletedIndexes != null && !batchDeletedIndexes.isEmpty()) {
            trimCoveredBatchIndexes(newMarkDeletePosition);
        }
        // markDelete-position and clear out deletedMsgSet
        markDeletePosition = newMarkDeletePosition;
        ackVersion++;
        individualDeletedMessages.removeAtMost(markDeletePosition.getLedgerId(), markDeletePosition.getEntryId());

        MutableBoolean readPositionUpdated = new MutableBoolean(false);
        Position updatedReadPosition = READ_POSITION_UPDATER.updateAndGet(this, currentReadPosition -> {
            if (currentReadPosition.compareTo(markDeletePosition) <= 0) {
                // If the position that is mark-deleted is past the read position, it
                // means that the client has skipped some entries. We need to move
                // read position forward
                Position newReadPosition = isNonDurableReadCompacted()
                        ? markDeletePosition.getNext()
                        : ledger.getNextValidPosition(markDeletePosition);
                log.debug()
                        .attr("oldReadPosition", currentReadPosition)
                        .attr("readPosition", newReadPosition)
                        .attr("markDeletePosition", markDeletePosition)
                        .log("Moved read position");
                readPositionUpdated.setTrue();
                return newReadPosition;
            } else {
                return currentReadPosition;
            }
        });
        if (readPositionUpdated.booleanValue()) {
            ledger.onCursorReadPositionUpdated(this, updatedReadPosition);
        }

        return newMarkDeletePosition;
    }

    private boolean isNonDurableReadCompacted() {
        return this instanceof NonDurableCursorImpl cursor && cursor.isReadCompacted();
    }

    // Called under the cursor write lock. A lagging writer must not let the covered prefix grow
    // without bound or count against the live cursor's persistence limit. Never evict a live index.
    private void trimCoveredBatchIndexes(Position through) {
        int limit = isDurable() ? Math.max(0, getConfig().getMaxBatchDeletedIndexToPersist()) : 0;
        int excess = batchDeletedIndexes.size() - limit;
        while (excess-- > 0) {
            Position first = batchDeletedIndexes.firstKey();
            if (first.compareTo(through) > 0) {
                break;
            }
            batchDeletedIndexes.remove(first);
        }
    }

    private void putBatchIndex(Position position, BitSet bitmap, boolean newIndex) {
        batchDeletedIndexes.put(newIndex ? PositionFactory.create(position) : position, bitmap);
        if (newIndex) {
            trimCoveredBatchIndexes(markDeletePosition);
        }
    }

    // Both ordinary writes and publication of a seeded ledger make the covered prefix disposable.
    private void recordPersistedPosition(Position position) {
        if (batchDeletedIndexes != null && !batchDeletedIndexes.isEmpty()
                && batchDeletedIndexes.firstKey().compareTo(position) <= 0) {
            if (batchDeletedIndexes.lastKey().compareTo(position) <= 0) {
                batchDeletedIndexes.clear();
            } else {
                batchDeletedIndexes.headMap(position, true).clear();
            }
        }
        persistentMarkDeletePosition = position;
    }

    // A queued cumulative ACK may already have consumed ranges that still belong to an older
    // checkpoint. Only restore actual individual ACKs, never the gap up to the live mark.
    private PositionRangeSet individualAcksForPersistence(Position position) {
        PositionInfo previous = reusablePositionInfo;
        if (position.compareTo(markDeletePosition) >= 0 || (previous.getIndividualDeletedMessagesCount() == 0
                && previous.getIndividualDeletedMessageRangesCount() == 0)) {
            return individualDeletedMessages;
        }
        PositionRangeSet ranges = new PositionRangeSet(positionRangeConverter, false);
        if (previous.getIndividualDeletedMessagesCount() == 0) {
            ranges.build(decodeIndividualAckRanges(previous));
        } else {
            for (int i = 0; i < previous.getIndividualDeletedMessagesCount(); i++) {
                addIndividualAckRange(ranges, previous.getIndividualDeletedMessageAt(i));
            }
        }
        ranges.removeAtMost(position.getLedgerId(), position.getEntryId());
        individualDeletedMessages.forEachRawRange((lowerKey, lowerValue, upperKey, upperValue) -> {
            ranges.addOpenClosed(lowerKey, lowerValue, upperKey, upperValue);
            return true;
        });
        return ranges;
    }

    @Override
    public void asyncMarkDelete(final Position position, final MarkDeleteCallback callback, final Object ctx) {
        asyncMarkDelete(position, Collections.emptyMap(), callback, ctx);
    }

    private final class MarkDeletingMarkedPosition extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        public MarkDeletingMarkedPosition(String s) {
            super(s);
        }
    }

    @Override
    public void asyncMarkDelete(final Position position, Map<String, Long> properties,
            final MarkDeleteCallback callback, final Object ctx) {
        AckGeneration generation = ctx instanceof FlushContext flush ? flush.generation() : resetGeneration;
        requireNonNull(position);

        if (isClosed()) {
            callback.markDeleteFailed(new ManagedLedgerException
                    .CursorAlreadyClosedException("Cursor was already closed"), ctx);
            return;
        }

        if (activeReset != null) {
            log.debug().attr("position", position).log("Cursor reset in progress, ignoring mark delete");
            callback.markDeleteFailed(
                    new ManagedLedgerException("Reset cursor in progress - unable to mark delete position "
                            + position.toString()),
                    ctx);
            return;
        }

        log.debug().attr("position", position).log("Mark delete");

        // Snapshot all positions into local variables to avoid race condition.
        Position newPosition = ackBatchPosition(position, generation);
        Position moveForwardPosition = newPosition;
        Position markDeletePos = markDeletePosition;
        Position lastConfirmedEntry = ledger.getLastConfirmedEntry();
        boolean shouldCursorMoveForward = false;
        try {
            if (lastConfirmedEntry.getLedgerId() >= newPosition.getLedgerId()) {
                // Read the next ledger before the ledger info: while a ledger is open, its info has entries == 0,
                // and the closed info is stored before the next ledger is added. Reading in the other order could
                // pair the open ledger's info with the next ledger of a concurrent rollover and skip its entries.
                Long nextValidLedger = ledger.getNextValidLedger(newPosition.getLedgerId());
                LedgerInfo curMarkDeleteLedgerInfo = ledger.getLedgerInfo(newPosition.getLedgerId()).get();
                // Intentionally accept an entryId past the end of a closed ledger, though the entry does not exist.
                // Moving to nextValidLedger:-1 has the same effect as mark-deleting the last real entry in that ledger.
                shouldCursorMoveForward = (nextValidLedger != null)
                        && (curMarkDeleteLedgerInfo != null
                        && newPosition.getEntryId() + 1 >= curMarkDeleteLedgerInfo.getEntries());
                if (shouldCursorMoveForward) {
                    moveForwardPosition = PositionFactory.create(nextValidLedger, -1);
                }
            } else {
                Long nextValidLedger = ledger.getNextValidLedger(lastConfirmedEntry.getLedgerId());
                shouldCursorMoveForward = (nextValidLedger != null)
                        && (newPosition.getLedgerId() == nextValidLedger)
                        && (newPosition.getEntryId() == -1);
            }
        } catch (Exception e) {
            log.warn().exception(e).log("Failed to get ledger entries while setting mark-delete-position");
        }

        if (shouldCursorMoveForward) {
            log.info()
                    .attr("markDeletePosition", markDeletePos)
                    .attr("position", moveForwardPosition)
                    .attr("lastConfirmedEntry", lastConfirmedEntry)
                    .attr("requestedPosition", position)
                    .attr("ackBatchPosition", newPosition)
                    .log("Moving mark-delete position since all entries have been consumed");
        } else if (lastConfirmedEntry.compareTo(newPosition) < 0) {
            // If newPosition>lastConfirmedEntry and current ledger entries are not fully consumed,
            // in which case the newPosition is an invalid mark delete position.
            log.debug()
                    .attr("position", newPosition)
                    .attr("requestedPosition", position)
                    .attr("lastConfirmedEntry", lastConfirmedEntry)
                    .log("Failed mark delete: position is ahead of last confirmed entry");
            callback.markDeleteFailed(new ManagedLedgerException("Invalid mark deleted position"), ctx);
            return;
        }

        IllegalArgumentException markDeleteFailure = null;
        boolean covered = false;
        MarkDeleteEntry inherited = null;
        lock.writeLock().lock();
        try {
            covered = generation != resetGeneration;
            if (!covered && ctx instanceof FlushContext flush) {
                // Retry the accepted checkpoint without replaying an ACK against a newer live mark.
                // Remember an equivalent ledger boundary even when this flush is throttled or retried after trim.
                if (newPosition.equals(markDeletePosition) && moveForwardPosition.getEntryId() == -1
                        && moveForwardPosition.getLedgerId() > newPosition.getLedgerId()) {
                    moveForwardPosition = setAcknowledgedPosition(moveForwardPosition);
                    flushRollover = new FlushRollover(flush.originalPosition(), moveForwardPosition);
                } else if (moveForwardPosition.equals(markDeletePosition)) {
                    // Keep the live checkpoint (including its acknowledged-ledger-boundary marker) when a
                    // concurrent mark-delete already advanced to the same ledger boundary.
                    moveForwardPosition = markDeletePosition;
                } else if (moveForwardPosition.getEntryId() == -1
                        && moveForwardPosition.getLedgerId() > newPosition.getLedgerId()
                        && (newPosition.getEntryId() >= 0 || newPosition.isAcknowledgedLedgerBoundary())) {
                    // A throttled ACK can move past this flush. Mark only the checkpoint being persisted.
                    moveForwardPosition = new ImmutablePositionImpl(moveForwardPosition.getLedgerId(), -1, true);
                }
            } else if (!covered) {
                if (properties == null && isDurable()) {
                    inherited = lastMarkDeleteEntry;
                }
                moveForwardPosition = setAcknowledgedPosition(moveForwardPosition);
            }
        } catch (IllegalArgumentException e) {
            // A concurrent mark-delete may have already advanced past the requested position. The skip/clear
            // wrappers treat that failure as completion, so this callback can reenter the dispatcher.
            // Dispatch can hold its monitor while taking the cursor read lock for replay. Calling back under
            // this write lock would invert that lock order (cursor -> dispatcher) and could deadlock.
            // Save the exception and invoke the callback only after finally has released the cursor lock.
            markDeleteFailure = e;
        } finally {
            lock.writeLock().unlock();
        }
        if (markDeleteFailure != null) {
            callback.markDeleteFailed(getManagedLedgerException(markDeleteFailure), ctx);
            return;
        }

        if (covered) {
            callback.markDeleteComplete(ctx);
            return;
        }
        // The compactor deletes its previous ledger on success. Its new ledger ID must be durable first.
        if (markDeleteLimiter != null && !isCompactionCursor() && !markDeleteLimiter.tryAcquire()) {
            if (ctx instanceof FlushContext) {
                isDirty = true;
                callback.markDeleteComplete(ctx);
                return;
            }
            if (updateLastMarkDeleteEntryToLatest(moveForwardPosition, properties,
                    generation.withContext(null, inherited))) {
                callback.markDeleteComplete(ctx);
                return;
            }
        }
        Object admission = isDurable() && !(ctx instanceof FlushContext) ? generation.withContext(ctx, inherited) : ctx;
        internalAsyncMarkDelete(moveForwardPosition, properties, callback, admission, null);
    }

    private Position ackBatchPosition(Position position, AckGeneration generation) {
        return AckSetStateUtil.maybeGetAckSetState(position)
                .map(AckSetState::getAckSet)
                .map(ackSet -> {
                    if (batchDeletedIndexes == null) {
                        return ledger.getPreviousPosition(position);
                    }
                    final var givenBitSet = BitSet.valueOf(ackSet);
                    // Merge with individual ACKs under the same lock, without mutating a published bitmap.
                    lock.writeLock().lock();
                    try {
                        BitSet previous = batchDeletedIndexes.get(position);
                        if (previous != null) {
                            givenBitSet.and(previous);
                        }
                        if (generation != resetGeneration || givenBitSet.isEmpty()
                                || internalIsMessageDeleted(position)) {
                            // Retire the previous bitmap together with the cumulative advance.
                            return PositionFactory.create(position.getLedgerId(), position.getEntryId());
                        }
                        putBatchIndex(position, givenBitSet, previous == null);
                        return ledger.getPreviousPosition(position);
                    } finally {
                        lock.writeLock().unlock();
                    }
                })
                .orElse(position);
    }

    // A later implicit checkpoint can cover the position without covering an explicit property update.
    // Publish the merged entry before re-arming flush, just as for a throttled ACK.
    private void retainSkippedProperties(MarkDeleteEntry entry) {
        MarkDeleteEntry current = lastMarkDeleteEntry;
        if (current == null || coveredByReset(entry)) {
            return;
        }
        MarkDeleteEntry updated = current.withLatestProperties(entry);
        if (updated != current && LAST_MARK_DELETE_ENTRY_UPDATER.compareAndSet(this, current, updated)) {
            isDirty = true;
        }
    }

    // Called under pendingMarkDeleteOps. A queued write represents the whole batch up to that point,
    // even if a lower ACK passed validation earlier but acquired the queue lock later.
    private MarkDeleteEntry newMarkDeleteEntry(Position position, Map<String, Long> properties,
                                               MarkDeleteEntry pending, MarkDeleteCallback callback, Object ctx,
                                               Runnable alignAcknowledgeStatusAfterPersisted) {
        MarkDeleteEntry current = lastMarkDeleteEntry;
        if (current != null && current.resetsCursor) {
            // Delayed ACKs must still have their original properties if the reset fails.
            current = activeReset.previousCheckpoint;
        }
        // A backward reset can leave an older batch waiting for its read to finish.
        // The batch must never raise a new ACK above the live cursor.
        if (pending != null && !pending.resetsCursor
                && pending.positionForPersistence().compareTo(markDeletePosition) > 0) {
            pending = null;
        }
        if (alignAcknowledgeStatusAfterPersisted != null) {
            // A reset keeps the latest properties at admission even if it moves backwards.
            MarkDeleteEntry source = pending != null
                    ? pending.withLatestProperties(current, PositionFactory.LATEST) : current;
            return new MarkDeleteEntry(position, properties != null ? properties : source.properties,
                    source.propertiesPosition, source.propertiesOrder, callback, ctx,
                    alignAcknowledgeStatusAfterPersisted);
        }

        Position source = positionAfterRollover(position);
        Position target = source;
        if (pending != null && !pending.resetsCursor) {
            Position queued = pending.positionForPersistence();
            if (queued.compareTo(target) > 0) {
                target = queued;
            }
        }
        long order;
        if (ctx instanceof FlushContext flush) {
            source = flush.propertiesPosition();
            order = flush.propertiesOrder();
        } else if (properties != null) {
            order = ++nextPropertiesOrder;
        } else if (ctx instanceof AckContext implicit && implicit.propertiesPosition != null
                && positionAfterRollover(implicit.propertiesPosition).compareTo(target) <= 0) {
            properties = implicit.properties;
            source = implicit.propertiesPosition;
            order = implicit.propertiesOrder;
        } else if (current != null && !current.resetsCursor
                && positionAfterRollover(current.propertiesPosition).compareTo(target) <= 0) {
            properties = current.properties;
            source = current.propertiesPosition;
            order = current.propertiesOrder;
        } else {
            properties = Collections.emptyMap();
            source = PositionFactory.EARLIEST;
            order = 0;
        }
        MarkDeleteEntry entry = new MarkDeleteEntry(target, properties, source, order, callback,
                callback == null ? null : ctx, null);
        return entry.withLatestProperties(pending).withLatestProperties(current);
    }

    // A late explicit ACK can update properties inherited at a higher position without rewinding it.
    private MarkDeleteEntry advanceCheckpoint(MarkDeleteEntry entry) {
        return LAST_MARK_DELETE_ENTRY_UPDATER.updateAndGet(this, last -> {
            if (last != null && last.newPosition.compareTo(entry.newPosition) > 0) {
                return last.withLatestProperties(entry);
            }
            return entry.withLatestProperties(last);
        });
    }

    protected void internalAsyncMarkDelete(final Position newPosition, Map<String, Long> properties,
            final MarkDeleteCallback callback, final Object ctx, Runnable alignAcknowledgeStatusAfterPersisted) {
        ledger.mbean.addMarkDeleteOp();

        Runnable afterUnlock = null;
        // We cannot write to the ledger during the switch, need to wait until the new metadata ledger is available
        synchronized (pendingMarkDeleteOps) {
            State current = state;
            if (ctx instanceof FlushContext flush) {
                if (current.isClosed() || flush.generation() != resetGeneration) {
                    return;
                }
                if (activeReset != null) {
                    isDirty = true;
                    return;
                }
            }
            // Alignment publishes the generation before clearing the reset entry. Read them in
            // the opposite order so a delayed ACK cannot join a subsequent reset.
            boolean resetting = resetWriteInProgress();
            MarkDeleteEntry last = lastPendingMarkDelete();
            // A compactor reset only seeks. Queue it behind outstanding reads like an ordinary write,
            // using the accepted checkpoint, so a concurrent compaction ACK keeps its ledger ID.
            boolean seek = alignAcknowledgeStatusAfterPersisted != null && isCompactionCursor();
            MarkDeleteEntry mdEntry = newMarkDeleteEntry(seek ? lastMarkDeleteEntry.newPosition : newPosition,
                    properties, last, callback, ctx, seek ? null : alignAcknowledgeStatusAfterPersisted);
            afterUnlock = coveredByReset(mdEntry) ? mdEntry::triggerComplete
                    : submitMarkDelete(mdEntry, current, resetting);
        }
        if (afterUnlock != null) {
            afterUnlock.run();
        }
    }

    private @Nullable MarkDeleteEntry lastPendingMarkDelete() {
        MarkDeleteEntry last = pendingMarkDeleteOps.peekLast();
        return last == null || coveredByReset(last) ? null : last;
    }

    final boolean coveredByReset(MarkDeleteEntry entry) {
        return (entry.ctx instanceof AckContext ack && ack.generation() != resetGeneration)
                || (entry.ctx instanceof FlushContext flush && flush.generation() != resetGeneration);
    }

    private @Nullable Runnable submitMarkDelete(MarkDeleteEntry mdEntry, State current, boolean resetting) {
        // Closing or deletion can start after validation, before this ACK reaches the queue.
        if (current.isClosed()) {
            return () -> mdEntry.triggerFailed(new CursorAlreadyClosedException("Cursor was already closed"));
        }
        if (current == State.Uninitialized) {
            return () -> mdEntry.triggerFailed(new ManagedLedgerException("Cursor was in invalid state: " + current));
        }
        if (current == State.Open && !resetting && PENDING_READ_OPS_UPDATER.get(this) == 0) {
            return internalMarkDelete(mdEntry);
        }
        pendingMarkDeleteOps.add(mdEntry);
        return current == State.NoLedger && !resetting ? beginLedgerSwitch() : null;
    }

    private boolean resetWriteInProgress() {
        MarkDeleteEntry entry = lastMarkDeleteEntry;
        return activeReset != null && entry != null && entry.resetsCursor;
    }

    // Called under pendingMarkDeleteOps. Return any synchronous notification to run after unlocking.
    private @Nullable Runnable internalMarkDelete(final MarkDeleteEntry mdEntry) {
        if (coveredByReset(mdEntry)) {
            return mdEntry::triggerComplete;
        }
        // Deletion can start without the queue lock. In particular, don't mistake a failed switch
        // that entered Deleting for a successful switch with a writable ledger.
        State writeState = state;
        if (writeState.isClosed() && writeState != State.Closing) {
            return () -> mdEntry.triggerFailed(new CursorAlreadyClosedException("Cursor was already closed"));
        }
        // A cursor reset may move the mark-delete position backward, so it is never skipped in favor of a later
        // position persisted or being persisted by an acknowledgment
        if (!mdEntry.resetsCursor && persistentMarkDeletePosition != null
                && mdEntry.newPosition.compareTo(persistentMarkDeletePosition) < 0) {
            log.info()
                    .attr("position", mdEntry.newPosition)
                    .attr("persistentMarkDeletePosition", persistentMarkDeletePosition)
                    .log("Skipping mark delete update, persisted position is later");
            retainSkippedProperties(mdEntry);
            return mdEntry::triggerComplete;
        }

        // A higher position in flight can still fail both in BookKeeper and in the metadata store.
        // Complete late callers with that write's actual outcome. Equal positions can change properties.
        if (!mdEntry.resetsCursor && inProgressMarkDelete != null && !inProgressMarkDelete.resetsCursor
                && inProgressMarkDelete.newPosition.compareTo(mdEntry.newPosition) > 0) {
            retainSkippedProperties(mdEntry);
            inProgressMarkDelete.joinCallbacks(mdEntry);
            return null;
        }

        // A delayed explicit ACK can publish properties on a higher accepted checkpoint. An implicit
        // ACK or a flush must not inherit properties from a position beyond its own batch.
        MarkDeleteEntry accepted = lastMarkDeleteEntry;
        if (mdEntry.ctx instanceof AckContext ack && ack.propertiesPosition() == null
                && accepted != null && !accepted.resetsCursor && !isCompactionCursor()
                && accepted.positionForPersistence().compareTo(mdEntry.newPosition) > 0) {
            MarkDeleteEntry source = accepted.forPersistence().withLatestProperties(mdEntry);
            MarkDeleteEntry latest = mdEntry.copy(source.newPosition, source.properties, source);
            latest.callbackGroup = mdEntry.callbackGroup;
            mdEntry.callbackGroup = null;
            return persistMarkDelete(latest, writeState);
        }
        return persistMarkDelete(mdEntry, writeState);
    }

    private @Nullable Runnable persistMarkDelete(MarkDeleteEntry mdEntry, State writeState) {
        // Decide once, before publishing a reset checkpoint or counting a write. A concurrent delete
        // can invalidate the fallback, but it cannot turn a failed creation into a writable ledger.
        boolean canFallback = writeState == State.NoLedger && ledger.isNoMessagesAfterPos(mdEntry.newPosition)
                && state == State.NoLedger;
        if (writeState == State.NoLedger && mdEntry.resetsCursor && !canFallback) {
            return () -> mdEntry.triggerFailed(new ManagedLedgerException("Switch new cursor ledger failed"));
        }
        inProgressMarkDelete = mdEntry;
        INPROGRESS_MARKDELETE_PERSIST_POSITION_UPDATER.set(this, mdEntry.newPosition);

        // The counter is used to mark all the pending mark-delete request that were submitted to BK and that are not
        // yet finished. While we have outstanding requests we cannot close the current ledger, so the switch to new
        // ledger is postponed to when the counter goes to 0.
        PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER.incrementAndGet(this);

        ResetAckStateSnapshot resetAckStateSnapshot = mdEntry.resetsCursor ? activeReset : null;
        final CompletableFuture<Void> resetWrite;
        if (mdEntry.resetsCursor) {
            resetWrite = new CompletableFuture<>();
            resetWriteFuture = resetWrite;
            resetAckStateSnapshot.previousCheckpoint = LAST_MARK_DELETE_ENTRY_UPDATER.getAndSet(this, mdEntry);
        } else {
            resetWrite = null;
            advanceCheckpoint(mdEntry);
        }

        VoidCallback cb = new VoidCallback() {
            @Override
            public void operationComplete() {
                log.debug().attr("position", mdEntry.newPosition).log("Mark delete succeeded");

                // Remove from the individual deleted messages all the entries before the new mark delete
                // point.
                lock.writeLock().lock();
                try {
                    mdEntry.alignAcknowledgeStatus();
                } finally {
                    lock.writeLock().unlock();
                }

                notifyMarkDeletePositionUpdated(mdEntry.newPosition);
                writeFinished();
                mdEntry.triggerComplete();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                if (mdEntry.resetsCursor) {
                    LAST_MARK_DELETE_ENTRY_UPDATER.compareAndSet(ManagedCursorImpl.this, mdEntry,
                            resetAckStateSnapshot.previousCheckpoint);
                }
                isDirty = true;
                log.warn()
                        .attr("position", mdEntry.newPosition)
                        .log("Failed to mark delete position");
                log.debug()
                        .attr("messagesConsumedCounter", messagesConsumedCounter)
                        .attr("markDeletePosition", markDeletePosition)
                        .attr("readPosition", readPosition)
                        .log("Cursor mark delete failed");

                writeFinished();
                mdEntry.triggerFailed(exception);
            }

            private void writeFinished() {
                decrementPendingMarkDeleteCount(mdEntry);
                if (resetWrite != null) {
                    // Both outcomes have selected the checkpoint that close must persist. Release
                    // close before invoking caller callbacks, which can themselves close the cursor.
                    resetWrite.complete(null);
                }
            }
        };

        if (writeState != State.NoLedger) {
            persistPositionToLedger(cursorLedger, mdEntry, cb, false, resetAckStateSnapshot);
        } else if (canFallback) {
            log.error("Metadata ledger creation failed, try to persist the position in the metadata store.");
            PositionInfo resetAcks = resetAckStateSnapshot == null ? null : resetAckStateSnapshot.positionInfo
                    .addAllProperties(buildPropertiesMap(mdEntry.properties))
                    .addAllBatchedEntryDeletionIndexInfos(
                            buildBatchEntryDeletionIndexInfoList(resetAckStateSnapshot.batchDeletedIndexes));
            return () -> persistPositionToMetaStore(mdEntry, cb, resetAcks);
        } else {
            // A regular ACK still needs the failure path to make the checkpoint available for retry.
            return () -> cb.operationFailed(new ManagedLedgerException("Switch new cursor ledger failed"));
        }
        return null;
    }

    final void notifyMarkDeletePositionUpdated(Position position) {
        try {
            ledger.onCursorMarkDeletePositionUpdated(this, position);
        } catch (RejectedExecutionException rejected) {
            // The position is already durable. A stopped worker can reject background trimming.
            log.debug().exception(rejected).attr("position", position)
                    .log("Worker stopped after persisting cursor position");
        }
    }

    @Override
    public void delete(final Position position) throws InterruptedException, ManagedLedgerException {
        delete(Collections.singletonList(position));
    }

    @Override
    public void asyncDelete(Position pos, final AsyncCallbacks.DeleteCallback callback, Object ctx) {
        asyncDelete(Collections.singletonList(pos), callback, ctx);
    }

    @Override
    public void delete(Iterable<Position> positions) throws InterruptedException, ManagedLedgerException {
        requireNonNull(positions);

        class Result {
            ManagedLedgerException exception = null;
        }

        final Result result = new Result();
        final CountDownLatch counter = new CountDownLatch(1);
        final AtomicBoolean timeout = new AtomicBoolean(false);

        asyncDelete(positions, new AsyncCallbacks.DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                if (timeout.get()) {
                    log.warn()
                            .attr("positions", positions)
                            .log("Delete operation timeout, callback deleteComplete");
                }

                counter.countDown();
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;

                if (timeout.get()) {
                    log.warn()
                            .attr("positions", positions)
                            .log("Delete operation timeout, callback deleteFailed");
                }

                counter.countDown();
            }
        }, null);

        if (!counter.await(ManagedLedgerImpl.AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            timeout.set(true);
            log.warn()
                    .attr("positions", positions)
                    .log("Delete operation timeout, no callback triggered");
            throw new ManagedLedgerException("Timeout during delete operation");
        }

        if (result.exception != null) {
            throw result.exception;
        }
    }

    // Retained entry counts and the next valid ledger position cannot prove continuity after a trim.
    // The compacted ledger may still contain unacknowledged entries after this position.
    private boolean isTrimmedCompactedPosition(Position position) {
        return this instanceof NonDurableCursorImpl cursor && cursor.isReadCompacted()
                && ledger.getOptionalLedgerInfo(position.getLedgerId()).isEmpty();
    }

    /**
     * Adds an entry acknowledged as a whole to the individually deleted messages, unless it was deleted. Called with
     * the write lock held.
     *
     * @return whether the entry was added, false when it was already deleted
     */
    private boolean deleteWholeEntry(Position position) {
        long ledgerId = position.getLedgerId();
        long entryId = position.getEntryId();
        if (entryId >= 0 && entryId <= Integer.MAX_VALUE && position.compareTo(markDeletePosition) > 0) {
            // The common case: check that it wasn't deleted and delete it in one lookup
            return individualDeletedMessages.addIfAbsent(ledgerId, entryId);
        }
        if (internalIsMessageDeleted(position)) {
            return false;
        }
        // Add a range (prev, pos] to the set. Adding the previous entry as an open limit to the range will
        // make the RangeSet recognize the "continuity" between adjacent Positions.
        // Before https://github.com/apache/pulsar/pull/21105 is merged, the range does not support crossing
        // multi ledgers, so the first position's entryId maybe "-1".
        if (entryId >= 0) {
            // For entry zero, keep the lower bound in this ledger, as before.
            individualDeletedMessages.addOpenClosed(ledgerId, entryId - 1, ledgerId, entryId);
        } else {
            Position previousPosition = ledger.getPreviousPosition(position);
            individualDeletedMessages.addOpenClosed(previousPosition.getLedgerId(),
                    previousPosition.getEntryId(), ledgerId, entryId);
        }
        return true;
    }

    @Override
    public void asyncDelete(Iterable<Position> positions, AsyncCallbacks.DeleteCallback callback, Object ctx) {
        asyncDelete(positions, callback, ctx, null);
    }

    private void asyncDelete(Iterable<Position> positions, AsyncCallbacks.DeleteCallback callback, Object ctx,
                             ReadGeneration generation) {
        if (isClosed()) {
            callback.deleteFailed(new ManagedLedgerException
                    .CursorAlreadyClosedException("Cursor was already closed"), ctx);
            return;
        }

        Position newMarkDeletePosition = null;

        lock.writeLock().lock();
        // An automatic skip must still belong to the read that encountered the lost entries.
        if (generation != null && !isCurrentRead(generation)) {
            lock.writeLock().unlock();
            callback.deleteComplete(ctx);
            return;
        }
        // Once the reset batch has been submitted, an individual ACK computed against the old
        // position cannot join it. Alignment replaces the reset entry under this same write lock.
        if (resetWriteInProgress()) {
            lock.writeLock().unlock();
            callback.deleteFailed(new ManagedLedgerException.CursorResetInProgressException(), ctx);
            return;
        }
        AckContext admission = resetGeneration.withContext(null, lastMarkDeleteEntry);
        boolean skipMarkDeleteBecauseAckedNothing = false;
        boolean batchAckChanged = false;
        try {
            log.debug()
                    .attr("positions", positions)
                    .attr("deletedMessages", individualDeletedMessages)
                    .attr("markDeletePosition", markDeletePosition)
                    .log("Deleting individual messages");

            for (Position pos : positions) {
                Position position  = requireNonNull(pos);
                if (ledger.getLastConfirmedEntry().compareTo(position) < 0) {
                    log.debug()
                            .attr("position", position)
                            .attr("ledger_getLastConfirmedEntry", ledger.getLastConfirmedEntry())
                            .log("Failed mark delete: position is ahead of last confirmed entry");
                    callback.deleteFailed(new ManagedLedgerException("Invalid mark deleted position"), ctx);
                    return;
                }

                // A duplicate cannot retire a partial ACK needed if the cumulative write is cancelled.
                if (batchDeletedIndexes != null && position.compareTo(markDeletePosition) <= 0) {
                    continue;
                }
                long[] ackSet = AckSetStateUtil.getAckSetArrayOrNull(position);
                if (ackSet == null || ackSet.length == 0) {
                    if (batchDeletedIndexes != null) {
                        batchDeletedIndexes.remove(position);
                    }
                    if (deleteWholeEntry(position)) {
                        MSG_CONSUMED_COUNTER_UPDATER.incrementAndGet(this);
                        log.debug().attr("deletedMessages", individualDeletedMessages)
                                .log("Individually deleted messages");
                    } else {
                        log.debug().attr("position", position).log("Position was already deleted");
                    }
                    continue;
                }
                if (internalIsMessageDeleted(position)) {
                    if (batchDeletedIndexes != null) {
                        batchDeletedIndexes.remove(position);
                    }
                    log.debug().attr("position", position).log("Position was already deleted");
                    continue;
                }
                if (batchDeletedIndexes != null) {
                    final var givenBitSet = BitSet.valueOf(ackSet);
                    // Readers can still hold the previous bitmap. Publish a new value under the cursor lock.
                    BitSet previous = batchDeletedIndexes.get(position);
                    if (previous != null) {
                        givenBitSet.and(previous);
                    }
                    boolean changed = !givenBitSet.equals(previous);
                    batchAckChanged |= changed;
                    if (givenBitSet.isEmpty()) {
                        Position previousPosition = ledger.getPreviousPosition(position);
                        individualDeletedMessages.addOpenClosed(previousPosition.getLedgerId(),
                            previousPosition.getEntryId(),
                            position.getLedgerId(), position.getEntryId());
                        MSG_CONSUMED_COUNTER_UPDATER.incrementAndGet(this);
                        batchDeletedIndexes.remove(position);
                    } else if (changed) {
                        putBatchIndex(position, givenBitSet, previous == null);
                    }
                }
            }

            if (individualDeletedMessages.isEmpty()) {
                // No changes to individually deleted messages, so nothing to do at this point
                skipMarkDeleteBecauseAckedNothing = true;
                return;
            }

            // If the lower bound of the range set is the current mark delete position, then we can trigger a new
            // mark-delete to the upper bound of the first range segment
            Range<Position> range = individualDeletedMessages.firstRange();

            // If the upper bound is before the mark-delete position, we need to move ahead as these
            // individualDeletedMessages are now irrelevant
            if (range.upperEndpoint().compareTo(markDeletePosition) <= 0) {
                individualDeletedMessages.removeAtMost(markDeletePosition.getLedgerId(),
                        markDeletePosition.getEntryId());
                range = individualDeletedMessages.firstRange();
            }

            if (range == null) {
                // The set was completely cleaned up now
                skipMarkDeleteBecauseAckedNothing = true;
                return;
            }

            // If the lowerBound is ahead of MarkDelete, verify if there are any entries in-between
            if (range.lowerEndpoint().compareTo(markDeletePosition) <= 0
                    || (ledger.getNumberOfEntries(Range.openClosed(markDeletePosition, range.lowerEndpoint())) <= 0
                    && !isTrimmedCompactedPosition(markDeletePosition))) {

                log.debug().attr("range", range).log("Found a position range to mark delete");

                newMarkDeletePosition = range.upperEndpoint();
            }

            if (newMarkDeletePosition != null) {
                newMarkDeletePosition = setAcknowledgedPosition(newMarkDeletePosition);
            } else {
                newMarkDeletePosition = markDeletePosition;
            }
        } catch (Exception e) {
            log.warn()
                    .attr("errorMessage", e.getMessage())
                    .exception(e)
                    .log("Error while updating individualDeletedMessages");
            callback.deleteFailed(getManagedLedgerException(e), ctx);
            return;
        } finally {
            ackVersion++;
            lock.writeLock().unlock();
            if (skipMarkDeleteBecauseAckedNothing) {
                if (batchAckChanged) {
                    // A partial batch ACK changes cursor state without creating an individual-delete range
                    // that would otherwise schedule a mark-delete write.
                    updateLastMarkDeleteEntryToLatest(markDeletePosition, null, admission);
                }
                callback.deleteComplete(ctx);
            }
        }

        // Apply rate limiting to mark-delete operations
        if (markDeleteLimiter != null && !markDeleteLimiter.tryAcquire()
                && updateLastMarkDeleteEntryToLatest(newMarkDeletePosition, null, admission)) {
            callback.deleteComplete(ctx);
            return;
        }

        try {
            internalAsyncMarkDelete(newMarkDeletePosition, null, new MarkDeleteCallback() {
                @Override
                public void markDeleteComplete(Object ignored) {
                    callback.deleteComplete(ctx);
                }

                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ignored) {
                    callback.deleteFailed(exception, ctx);
                }
            }, admission, null);

        } catch (Exception e) {
            log.warn().attr("errorMessage", e.getMessage()).exception(e).log("Error doing asyncDelete");
            log.debug()
                    .attr("messagesConsumedCounter", messagesConsumedCounter)
                    .attr("markDeletePosition", markDeletePosition)
                    .attr("readPosition", readPosition)
                    .log("Cursor asyncDelete error");
            callback.deleteFailed(new ManagedLedgerException(e), ctx);
        }
    }

    // Return false when a reset is being written. Queue the ACK so its outcome follows that reset.
    private boolean updateLastMarkDeleteEntryToLatest(Position newPosition, Map<String, Long> properties,
                                                       AckContext admission) {
        synchronized (pendingMarkDeleteOps) {
            if (state.isClosed() || resetWriteInProgress()) {
                return false;
            }
            if (admission.generation() != resetGeneration) {
                return true;
            }
            MarkDeleteEntry pending = lastPendingMarkDelete();
            // A throttled ACK does not join the queued batch. Inherit properties only up to its own position.
            MarkDeleteEntry entry = newMarkDeleteEntry(newPosition, properties, null, null, admission, null);
            MarkDeleteEntry latest = advanceCheckpoint(entry.withLatestProperties(pending));
            if (pending != null && properties != null) {
                // Keep the pending write's checkpoint, even if another ACK overtakes it before it drains.
                MarkDeleteEntry updated = pending.withLatestProperties(latest);
                if (updated != pending) {
                    pendingMarkDeleteOps.removeLast();
                    pendingMarkDeleteOps.addLast(updated);
                }
            }
            // Publish the deferred checkpoint before flush() can observe its dirty flag.
            isDirty = true;
            return true;
        }
    }

    /**
     * Given a list of entries, filter out the entries that have already been individually deleted.
     *
     * @param entries
     *            a non-empty list of entries ordered by position; read paths normally return entries from one ledger
     * @return a list of entries not containing deleted messages
     */
    List<Entry> filterReadEntries(List<Entry> entries) {
        return filterReadEntries(entries, false);
    }

    List<Entry> filterReadEntries(List<Entry> entries, boolean checkCumulative) {
        List<Entry> kept;
        lock.readLock().lock();
        try {
            kept = filterReadEntriesLocked(entries, checkCumulative, null);
        } finally {
            lock.readLock().unlock();
        }
        releaseFiltered(entries, kept);
        return kept;
    }

    private List<Entry> filterReadEntriesLocked(List<Entry> entries, boolean checkCumulative, Position floor) {
        if (entries.isEmpty()) {
            return entries;
        }
        Entry first = entries.get(0);
        Entry last = entries.get(entries.size() - 1);
        long ledgerId = first.getLedgerId();
        long firstId = first.getEntryId();
        Position acknowledged = checkCumulative ? markDeletePosition : null;
        if (ledgerId == last.getLedgerId() && firstId <= last.getEntryId()
                && (floor == null || floor.compareTo(ledgerId, firstId) <= 0)
                && (acknowledged == null || acknowledged.compareTo(ledgerId, firstId) < 0)
                && !individualDeletedMessages.containsAny(ledgerId, firstId, last.getEntryId())) {
            return entries;
        }

        List<Entry> kept = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            long id = entry.getLedgerId();
            long offset = entry.getEntryId();
            if ((floor != null && floor.compareTo(id, offset) > 0)
                    || (acknowledged != null && acknowledged.compareTo(id, offset) >= 0)
                    || individualDeletedMessages.contains(id, offset)) {
                continue;
            }
            kept.add(entry);
        }
        return kept;
    }

    // The kept entries form an ordered subsequence. Release the rest outside the cursor lock,
    // without allocating a second list for the discarded entries.
    private static void releaseFiltered(List<Entry> batch, List<Entry> kept) {
        if (batch == kept) {
            return;
        }
        int index = 0;
        for (Entry entry : batch) {
            if (index < kept.size() && entry == kept.get(index)) {
                index++;
            } else {
                entry.release();
            }
        }
    }

    // Combine filtering and the position commit in one critical section. A concurrent replay
    // can reserve the first entry, and a cumulative ACK can overtake a storage read.
    List<Entry> commitRead(OpReadEntry op, List<Entry> batch, Position last, boolean scanned, long bytes) {
        Position updated = null;
        List<Entry> kept;
        lock.writeLock().lock();
        try {
            if (!isCurrentRead(op.generation)) {
                return null;
            }
            kept = filterReadEntriesLocked(batch, true, readPosition);
            if (op.ownsRead && !op.hasReadEntries() && !kept.isEmpty()) {
                // Reuse the position before advancing. A later ledger can still be in flight at deletion.
                op.generation.slot.setRelease(readPosition);
            }
            Position next;
            if (last == null) {
                // A failed range read only owns its contiguous, deliverable prefix.
                next = kept.isEmpty() ? readPosition
                        : getNextAvailablePosition(kept.get(kept.size() - 1).getPosition());
            } else {
                next = scanned || batch.size() != kept.size() ? getNextAvailablePosition(last) : last.getNext();
                updateReadStats(batch.size(), bytes);
            }
            if (next.compareTo(readPosition) > 0) {
                readPosition = next;
                updated = next;
            }
            op.nextReadPosition = readPosition;
        } finally {
            lock.writeLock().unlock();
        }
        releaseFiltered(batch, kept);
        if (updated != null) {
            notifyReadPositionUpdated(updated);
        }
        return kept;
    }

    @Override
    public synchronized String toString() {
        return MoreObjects.toStringHelper(this)
                .add("ledger", ledger.getName())
                .add("name", name)
                .add("ackPos", markDeletePosition)
                .add("readPos", readPosition)
                .toString();
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public long getLastActive() {
        return Math.abs(lastActive);
    }

    @VisibleForTesting
    void setLastActive(long lastActive) {
        this.lastActive = lastActive;
    }

    @Override
    public void updateLastActive() {
        long previous = LAST_ACTIVE_UPDATER.getAndSet(this, System.currentTimeMillis());
        if (previous < 0 && idlePersisted) {
            // Let the next flush persist that the cursor is not idle anymore
            isDirty = true;
        }
    }

    @Override
    public void markIdle() {
        long now = System.currentTimeMillis();
        // An idle cursor stays idle since the same time
        LAST_ACTIVE_UPDATER.updateAndGet(this, current -> current < 0 ? current : -now);
    }

    // A cursor that was not idle when it was persisted (or that was persisted by an older version) is idle since its
    // recovery, until its consumers, if any, come back
    private void recoverLastActive(long idleSince) {
        lastActive = idleSince > 0 ? -idleSince : -System.currentTimeMillis();
        idlePersisted = idleSince > 0;
    }

    private void updateIdlePersisted(long persistedLastActive) {
        idlePersisted = persistedLastActive < 0;
        if (idlePersisted && lastActive > 0) {
            // The cursor was used again while it was persisted as idle
            isDirty = true;
        }
    }

    @Override
    public boolean isDurable() {
        return true;
    }

    @Override
    public Position getReadPosition() {
        return readPosition;
    }

    @Override
    public Position getMarkDeletedPosition() {
        return markDeletePosition;
    }

    @Override
    public Position getPersistentMarkDeletedPosition() {
        return this.persistentMarkDeletePosition;
    }

    @Override
    public void rewind() {
        rewind(false);
    }

    @Override
    public void rewind(boolean readCompacted) {
        WaitingRead displaced;
        Position next;
        lock.writeLock().lock();
        try {
            next = readCompacted ? markDeletePosition.getNext() : ledger.getNextValidPosition(markDeletePosition);
            displaced = reposition(next);
        } finally {
            lock.writeLock().unlock();
        }
        finishReposition(next, displaced);
    }

    @Override
    public void seek(Position next, boolean force) {
        WaitingRead displaced;
        lock.writeLock().lock();
        try {
            if (!force && markDeletePosition != null && next.compareTo(markDeletePosition) <= 0) {
                next = ledger.getNextValidPosition(markDeletePosition);
            }
            displaced = reposition(next);
        } finally {
            lock.writeLock().unlock();
        }
        finishReposition(next, displaced);
    }

    // Called under the write lock, including when a persisted reset is applied. A registration is
    // detached exactly once, in competition with cancellation, notification and the delayed check.
    final WaitingRead reposition(Position next) {
        readPosition = next;
        readGeneration = new ReadGeneration();
        WaitingRead waiting = waitingReadOp;
        return waiting != null && waiting != WAITING_READ_FOR_CLOSED_CURSOR
                && WAITING_READ_OP_UPDATER.compareAndSet(this, waiting, null) ? waiting : null;
    }

    final void finishReposition(Position next, WaitingRead displaced) {
        notifyReadPositionUpdated(next);
        completeDisplacedWait(displaced);
    }

    private static void completeDisplacedWait(WaitingRead displaced) {
        if (displaced != null) {
            displaced.op.completeWaitingRead();
        }
    }

    final State beginClose(State target) {
        lock.writeLock().lock();
        try {
            State previous = changeStateIfNotClosed(target);
            if (!previous.isClosed()) {
                readGeneration = new ReadGeneration();
            }
            return previous;
        } finally {
            lock.writeLock().unlock();
        }
    }

    @VisibleForTesting
    boolean closeCursorLedger() throws BKException, InterruptedException {
        if (cursorLedger != null) {
            cursorLedger.close();
            return true;
        }
        return false;
    }

    @Override
    public void close() throws InterruptedException, ManagedLedgerException {
        class Result {
            ManagedLedgerException exception = null;
        }

        final Result result = new Result();
        final CountDownLatch latch = new CountDownLatch(1);
        asyncClose(new AsyncCallbacks.CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
                log.debug("Successfully closed ledger");
                latch.countDown();
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                log.warn().exception(exception).log("Closing ledger failed");
                result.exception = exception;
                latch.countDown();
            }
        }, null);

        if (!latch.await(ManagedLedgerImpl.AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during close operation");
        }

        if (result.exception != null) {
            throw result.exception;
        }
    }

    /**
     * Persist given markDelete position to cursor-ledger or zk-metaStore based on max number of allowed unack-range
     * that can be persist in zk-metastore. If current unack-range is higher than configured threshold then broker
     * persists mark-delete into cursor-ledger else into zk-metastore.
     *
     * @param position
     * @param properties
     * @param callback
     * @param ctx
     */
    void persistPositionWhenClosing(Position position, Map<String, Long> properties,
            final AsyncCallbacks.CloseCallback callback, final Object ctx) {

        if (shouldPersistUnackRangesToLedger(position)) {
            persistPositionToLedger(cursorLedger, new MarkDeleteEntry(position, properties, null, null),
                    new VoidCallback() {
                        @Override
                        public void operationComplete() {
                            log.info()
                                    .attr("markDeletePosition", markDeletePosition)
                                    .attr("ledgerId", cursorLedger.getId())
                                    .log("Updated mark-delete position into cursor-ledger");
                            asyncCloseCursorLedger(callback, ctx);
                        }

                        @Override
                        public void operationFailed(ManagedLedgerException e) {
                            log.warn()
                                    .attr("ledgerId", cursorLedger.getId())
                                    .attr("errorMessage", e.getMessage())
                                    .log("Failed to persist mark-delete position into cursor-ledger");
                            callback.closeFailed(e, ctx);
                        }
                    }, true);
        } else {
            persistPositionMetaStore(-1, position, properties, new MetaStoreCallback<Void>() {
                @Override
                public void operationComplete(Void result, Stat stat) {
                    log.info().attr("markDeletePosition", markDeletePosition).log("Closed cursor");
                    // At this point the position had already been safely stored in the cursor z-node
                    closeReadOnlyCursorLedger();
                    callback.closeComplete(ctx);
                    asyncDeleteLedger(cursorLedger);
                }

                @Override
                public void operationFailed(MetaStoreException e) {
                    log.warn().attr("errorMessage", e.getMessage()).log("Failed to update cursor info when closing");
                    // The cursor cannot be reused after a failed close. Release the local read handle,
                    // but preserve the ledger because its position is still needed for recovery.
                    closeReadOnlyCursorLedger();
                    callback.closeFailed(e, ctx);
                }
            }, true);
        }
    }

    private boolean shouldPersistUnackRangesToLedger(Position position) {
        lock.readLock().lock();
        try {
            return hasWritableCursorLedger()
                    // Recovery reads this ledger only if the cursor z-node references it. After a failed ledger switch,
                    // the position may have been stored in the z-node itself, which then references no ledger.
                    && managedCursorInfo.getCursorsLedgerId() == cursorLedger.getId()
                    && getConfig().getMaxUnackedRangesToPersist() > 0
                    && individualAcksForPersistence(position).size()
                            > getConfig().getMaxUnackedRangesToPersistInMetadataStore();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Receives the outcome of publishing a new cursor ledger in the cursor z-node.
     */
    private interface CursorLedgerPublicationCallback {
        /**
         * The cursor z-node references the new ledger.
         */
        void published(Stat stat);

        /**
         * The cursor z-node does not reference the new ledger, and the publication can no longer commit.
         */
        void rejected(MetaStoreException exception);

        /**
         * The publication may have committed, or may still commit. The cursor z-node may reference the new ledger
         * until it moves past {@code expectedVersion}, the version that the publication's CAS expected.
         */
        void uncertain(MetaStoreException exception, long expectedVersion);
    }

    private void publishCursorLedger(long cursorsLedgerId, Position position, Map<String, Long> properties,
                                     CursorLedgerPublicationCallback callback) {
        // A closing cursor waits for an in-flight ledger switch to finish, so let that switch publish its ledger.
        if (state.isClosed() && state != State.Closing) {
            // The worker may already be stopped. Reject directly so cleanup can release the switch.
            callback.rejected(new MetaStoreException(
                    new CursorAlreadyClosedException(name + " cursor already closed")));
            return;
        }

        // Sample the version and the properties as one pair: sampling them separately can pair
        // the fresh version with stale properties, and the store would then commit the stale map
        // under the fresh version, silently reverting an acknowledged property update.
        final Stat expectedStat;
        final Map<String, String> cursorPropertiesSnapshot;
        synchronized (cursorPropertiesLock) {
            expectedStat = this.cursorLedgerStat;
            cursorPropertiesSnapshot = this.cursorProperties;
        }
        final long lastActiveToPersist = lastActive;
        ManagedCursorInfo info = buildManagedCursorInfo(cursorsLedgerId, position, properties,
                cursorPropertiesSnapshot, lastActiveToPersist, false, null);
        // Assign the publication ID here rather than leave it to the store: reconciliation compares the stored record
        // with the complete attempted bytes, which must include the ID.
        info.setPublication(UUID.randomUUID().toString());
        byte[] attemptedBytes = info.toByteArray();
        updateCursorInfo(info, expectedStat,
                new MetaStoreCallback<Void>() {
                    @Override
                    public void operationComplete(Void result, Stat stat) {
                        // A property update may have moved the cache past this write before its reply arrived.
                        updateCursorLedgerStat(info, stat, expectedStat);
                        updateIdlePersisted(lastActiveToPersist);
                        callback.published(stat);
                    }

                    @Override
                    public void operationFailed(MetaStoreException e) {
                        // A failed response does not prove that the server did not commit the cursor CAS.
                        reconcileCursorLedgerPublication(info, attemptedBytes, expectedStat, lastActiveToPersist, e,
                                callback);
                    }
                });
    }

    private void reconcileCursorLedgerPublication(ManagedCursorInfo attempted, byte[] attemptedBytes,
                                                 Stat expectedStat, long lastActiveToPersist,
                                                 MetaStoreException originalError,
                                                 CursorLedgerPublicationCallback callback) {
        long expectedVersion = expectedStat != null ? expectedStat.getVersion() : -1L;
        ledger.getStore().asyncGetCursorInfo(ledger.getName(), name, new MetaStoreCallback<>() {
            @Override
            public void operationComplete(ManagedCursorInfo current, Stat stat) {
                boolean advancedSameNode = expectedStat != null && expectedStat.getCreationTimestamp() > 0
                        && stat.getCreationTimestamp() == expectedStat.getCreationTimestamp()
                        && stat.getVersion() > expectedStat.getVersion();
                boolean committed = advancedSameNode && Arrays.equals(attemptedBytes, current.toByteArray());
                boolean safeToDelete = advancedSameNode
                        && current.getCursorsLedgerId() != attempted.getCursorsLedgerId();
                Runnable fail = () -> {
                    if (safeToDelete) {
                        callback.rejected(originalError);
                    } else {
                        callback.uncertain(originalError, expectedVersion);
                    }
                };
                // Like other cursor z-node writes, a version conflict refreshes the cursor's version after an ownership
                // check. It does so even if the z-node's creation timestamp is unknown or has changed, e.g. after a
                // metadata store migration that keeps versions; otherwise every later publication would conflict.
                boolean refreshAfterBadVersion = originalError instanceof MetaStoreException.BadVersionException
                        && ledger.mlOwnershipChecker != null;
                if (!committed && !refreshAfterBadVersion) {
                    fail.run();
                    return;
                }

                CompletableFuture<Boolean> ownership = ledger.mlOwnershipChecker == null
                        ? CompletableFuture.completedFuture(true) : FutureUtil.supplySafely(ledger.mlOwnershipChecker);
                ownership.whenComplete((owned, error) -> {
                    Runnable completion = () -> {
                        // A closing cursor waits for an in-flight ledger switch to finish, so install
                        // the confirmed ledger while Closing only while that switch is still pending:
                        // the close then writes its final ACK snapshot to the new ledger. When no
                        // switch is in flight the close has already run (and failed) on its own, so
                        // the publication must fail and the committed ledger stays retained for a
                        // later owner instead of reopening the cursor. Only install while Closing
                        // when the read-back confirms this publication committed: otherwise the
                        // read-back found a newer checkpoint written by another owner, and
                        // installing its version would let the close write pass its version check
                        // and overwrite that checkpoint with this cursor's older ACK snapshot.
                        boolean switchStillPending;
                        synchronized (pendingMarkDeleteOps) {
                            switchStillPending = !ledgerSwitchFuture.isDone();
                        }
                        boolean mayInstallLedger = !state.isClosed()
                                || (state == State.Closing && switchStillPending && committed);
                        // Don't go back from a version that a concurrent write or refresh has moved past.
                        if (error == null && Boolean.TRUE.equals(owned) && mayInstallLedger
                                && updateCursorLedgerStat(current, stat, expectedStat)) {
                            if (committed) {
                                updateIdlePersisted(lastActiveToPersist);
                                callback.published(stat);
                                return;
                            }
                        }
                        fail.run();
                    };
                    try {
                        ledger.getExecutor().execute(completion);
                    } catch (RejectedExecutionException rejected) {
                        fail.run();
                    }
                });
            }

            @Override
            public void operationFailed(MetaStoreException readError) {
                log.debug().exceptionMessage(readError).log("Could not reconcile cursor ledger publication");
                callback.uncertain(originalError, expectedVersion);
            }
        });
    }

    // A new cursor can start at the same metadata version as its predecessor. Check deletion and
    // register the write together, so removal either waits for the PUT or prevents it altogether.
    private void updateCursorInfo(ManagedCursorInfo info, Stat expected, MetaStoreCallback<Void> callback) {
        boolean accepted;
        synchronized (cursorPropertiesLock) {
            State current = state;
            accepted = !current.isDeletingOrDeleted() && current != State.DeletingFailed
                    && ledger.beginCursorMetadataOperation();
            if (accepted) {
                pendingMetadataWrites++;
            }
        }
        if (!accepted) {
            callback.operationFailed(new MetaStoreException(new CursorAlreadyClosedException(name + " is closing")));
            return;
        }
        ledger.getStore().asyncUpdateCursorInfo(ledger.getName(), name, info, expected, new MetaStoreCallback<>() {
            @Override
            public void operationComplete(Void result, Stat stat) {
                metadataWriteFinished();
                callback.operationComplete(result, stat);
            }

            @Override
            public void operationFailed(MetaStoreException exception) {
                metadataWriteFinished();
                callback.operationFailed(exception);
            }
        });
    }

    // Called after changing state to Deleting. Never wait for BookKeeper or for user callbacks.
    CompletableFuture<Void> drainMetadataWrites() {
        synchronized (cursorPropertiesLock) {
            if (pendingMetadataWrites == 0) {
                return CompletableFuture.completedFuture(null);
            }
            if (metadataWritesDrained == null) {
                metadataWritesDrained = new CompletableFuture<>();
            }
            return metadataWritesDrained;
        }
    }

    private void metadataWriteFinished() {
        CompletableFuture<Void> drained = null;
        synchronized (cursorPropertiesLock) {
            if (--pendingMetadataWrites == 0) {
                // A failed deletion can reopen this cursor. A retry must wait for its own writes.
                drained = metadataWritesDrained;
                metadataWritesDrained = null;
            }
        }
        ledger.endCursorMetadataOperation();
        if (drained != null) {
            drained.complete(null);
        }
    }

    private ManagedCursorInfo buildManagedCursorInfo(long cursorsLedgerId, Position position,
            Map<String, Long> properties, Map<String, String> cursorPropertiesSnapshot, long lastActiveToPersist,
            boolean persistIndividualDeletedMessageRanges, @Nullable PositionInfo submitted) {
        ManagedCursorInfo info = new ManagedCursorInfo()
                .setCursorsLedgerId(cursorsLedgerId)
                .setMarkDeleteLedgerId(position.getLedgerId())
                .setMarkDeleteEntryId(position.getEntryId())
                .setLastActive(Math.abs(lastActiveToPersist));
        if (position.isAcknowledgedLedgerBoundary()) {
            info.setAcknowledgedLedgerBoundary(true);
        }
        if (lastActiveToPersist < 0) {
            info.setIdleSince(-lastActiveToPersist);
        }

        info.addAllCursorProperties(buildStringPropertiesMap(cursorPropertiesSnapshot));
        if (submitted != null) {
            info.addAllProperties(submitted.getPropertiesList());
            info.addAllIndividualDeletedMessages(submitted.getIndividualDeletedMessagesList());
            info.addAllBatchedEntryDeletionIndexInfos(submitted.getBatchedEntryDeletionIndexInfosList());
        } else {
            info.addAllProperties(buildPropertiesMap(properties));
            if (persistIndividualDeletedMessageRanges) {
                AckSnapshot acks;
                lock.writeLock().lock();
                try {
                    acks = snapshotAcknowledgments(position, null, false);
                } finally {
                    lock.writeLock().unlock();
                }
                info.addAllIndividualDeletedMessages(acks.messages());
                info.addAllBatchedEntryDeletionIndexInfos(acks.batches());
            }
        }
        return info;
    }

    private void persistPositionMetaStore(long cursorsLedgerId, Position position, Map<String, Long> properties,
            MetaStoreCallback<Void> callback, boolean persistIndividualDeletedMessageRanges) {
        persistPositionMetaStore(cursorsLedgerId, position, properties, callback,
                persistIndividualDeletedMessageRanges, null);
    }

    private void persistPositionMetaStore(long cursorsLedgerId, Position position, Map<String, Long> properties,
            MetaStoreCallback<Void> callback, boolean persistIndividualDeletedMessageRanges,
            @Nullable PositionInfo submitted) {
        if (state == State.Closed) {
            ledger.getExecutor().execute(() -> callback.operationFailed(new MetaStoreException(
                    new CursorAlreadyClosedException(name + " cursor already closed"))));
            return;
        }

        // Sample the version and the properties as one pair: sampling them separately can pair
        // the fresh version with stale properties, and the store would then commit the stale map
        // under the fresh version, silently reverting an acknowledged property update.
        final Stat lastCursorLedgerStat;
        final Map<String, String> cursorPropertiesSnapshot;
        synchronized (cursorPropertiesLock) {
            lastCursorLedgerStat = this.cursorLedgerStat;
            cursorPropertiesSnapshot = this.cursorProperties;
        }
        final long lastActiveToPersist = lastActive;

        // When closing we store the last mark-delete position in the z-node itself, so we won't need the cursor ledger,
        // hence we write it as -1. The cursor ledger is deleted once the z-node write is confirmed.
        ManagedCursorInfo cursorInfo = buildManagedCursorInfo(cursorsLedgerId, position, properties,
                cursorPropertiesSnapshot, lastActiveToPersist, persistIndividualDeletedMessageRanges, submitted);

        log.debug().attr("position", position).log("Closing cursor");

        updateCursorInfo(cursorInfo, lastCursorLedgerStat,
                new MetaStoreCallback<Void>() {
                    @Override
                    public void operationComplete(Void result, Stat stat) {
                        // A property update may have moved the cache past this write before its reply arrived.
                        updateCursorLedgerStat(cursorInfo, stat, lastCursorLedgerStat);
                        updateIdlePersisted(lastActiveToPersist);
                        callback.operationComplete(result, stat);
                    }

                    @Override
                    public void operationFailed(MetaStoreException topLevelException) {
                        if (topLevelException instanceof MetaStoreException.BadVersionException) {
                            log.warn()
                                    .exceptionMessage(topLevelException)
                                    .log("Failed to update cursor metadata due to version conflict");
                            // it means previous owner of the ml might have updated the version incorrectly. So, check
                            // the ownership and refresh the version again.
                            if (ledger.mlOwnershipChecker != null) {
                                FutureUtil.supplySafely(ledger.mlOwnershipChecker).whenComplete((hasOwnership, t) -> {
                                    if (t == null && Boolean.TRUE.equals(hasOwnership)) {
                                        ledger.getStore().asyncGetCursorInfo(ledger.getName(), name,
                                                new MetaStoreCallback<>() {
                                                    @Override
                                                    public void operationComplete(ManagedCursorInfo info, Stat stat) {
                                                        // A close waiting for this write must not overwrite the
                                                        // competing checkpoint using its freshly read version.
                                                        if (!state.isClosed()) {
                                                            updateCursorLedgerStat(info, stat, lastCursorLedgerStat);
                                                        }
                                                        // fail the top level call so that the caller can retry
                                                        callback.operationFailed(topLevelException);
                                                    }

                                                    @Override
                                                    public void operationFailed(MetaStoreException e) {
                                                        log.debug()
                                                                .attr("errorMessage", e.getMessage())
                                                                .log("Failed to refresh cursor metadata-version");
                                                        // fail the top level call so that the caller can retry
                                                        callback.operationFailed(topLevelException);
                                                    }
                                                });
                                    } else {
                                        // fail the top level call so that the caller can retry
                                        callback.operationFailed(topLevelException);
                                    }
                                });
                            } else {
                                callback.operationFailed(topLevelException);
                            }
                        } else {
                            callback.operationFailed(topLevelException);
                        }
                    }
                });
    }

    @Override
    public void asyncClose(final AsyncCallbacks.CloseCallback callback, final Object ctx) {
        CompletableFuture<Void> readyToClose;
        List<MarkDeleteEntry> failedMarkDeletes = Collections.emptyList();
        boolean alreadyClosing;
        Futures.CloseFuture result;
        synchronized (pendingMarkDeleteOps) {
            State previousState = beginClose(State.Closing);
            alreadyClosing = previousState.isClosed();
            if (!alreadyClosing) {
                closeResult = new Futures.CloseFuture();
                result = closeResult;
            } else {
                // A failed close leaves the cursor in Closing. Subsequent cleanup remains idempotent.
                result = previousState == State.Closing && !closeResult.isDone() ? closeResult : null;
            }
            // A switch owns its queued writes. Writes waiting only for reads can no longer be
            // submitted once the cursor is closing, even if the last read completes later.
            if (previousState == State.Open || previousState == State.NoLedger) {
                failedMarkDeletes = drainPendingMarkDeletes();
            }
            // The state can already be Open after the new ledger is installed while mark-deletes queued during
            // the switch are still being persisted. Keep waiting until the entire switch barrier is complete.
            readyToClose = ledgerSwitchFuture;
            if (ledgerSwitchFuture.isDone() && previousState == State.NoLedger
                    && PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER.get(this) > 0) {
                // A write to the cursor ledger failed and the position is being written to the cursor z-node instead.
                // The closing write replaces the same z-node, so it needs the version that this write results in.
                // Writes in progress to a working cursor ledger don't change the z-node: don't wait for bookies.
                submittedMarkDeletesFinished = new CompletableFuture<>();
                readyToClose = submittedMarkDeletesFinished;
            }
            if (!resetWriteFuture.isDone()) {
                readyToClose = CompletableFuture.allOf(readyToClose, resetWriteFuture);
            }
        }
        if (result == null) {
            callback.closeComplete(ctx);
            return;
        }
        ManagedLedgerImpl.notifyCloseResult(result, callback, ctx);
        if (alreadyClosing) {
            return;
        }
        closeWaitingCursor();
        setInactive();
        failUnsubmittedMarkDeletes(failedMarkDeletes);
        readyToClose.thenRun(() -> persistPositionAndCompleteClose(result, ctx))
                .exceptionally(error -> {
                    result.completeExceptionally(error);
                    return null;
                });
    }

    private void persistPositionAndCompleteClose(AsyncCallbacks.CloseCallback callback, Object ctx) {
        if (state != State.Closing) {
            // Deletion took ownership while close waited for a reset or a ledger switch.
            callback.closeComplete(ctx);
            return;
        }
        MarkDeleteEntry entry = lastMarkDeleteEntry.forPersistence();
        persistPositionWhenClosing(entry.newPosition, entry.properties,
                new AsyncCallbacks.CloseCallback() {

                    @Override
                    public void closeComplete(Object ctx) {
                        STATE_UPDATER.compareAndSet(ManagedCursorImpl.this, State.Closing, State.Closed);
                        callback.closeComplete(ctx);
                    }

                    @Override
                    public void closeFailed(ManagedLedgerException exception, Object ctx) {
                        log.warn("Persistent position failure when closing,"
                                + " the state will remain in state-closing"
                                + " and will no longer work");
                        callback.closeFailed(exception, ctx);
                    }
                }, ctx);
    }

    protected void closeWaitingCursor() {
        synchronized (registerToWaitingCursorsLock) {
            if (registeredToWaitingCursors) {
                ledger.removeWaitingCursor(this);
            }
        }
        WaitingRead waitingRead = WAITING_READ_OP_UPDATER.getAndSet(this, WAITING_READ_FOR_CLOSED_CURSOR);
        if (waitingRead != null && waitingRead != WAITING_READ_FOR_CLOSED_CURSOR) {
            waitingRead.op.failWaitingRead(new CursorAlreadyClosedException("Cursor is closing"));
        }
    }

    @VisibleForTesting
    void setReadPosition(Position newReadPositionInt) {
        if (this.markDeletePosition == null
                || newReadPositionInt.compareTo(this.markDeletePosition) > 0) {
            this.readPosition = newReadPositionInt;
            notifyReadPositionUpdated(newReadPositionInt);
        }
    }

    // A concurrent ACK or replay can move the continuation farther forward.
    Position advanceReadPosition(ReadGeneration generation, Position next) {
        lock.writeLock().lock();
        try {
            if (!isCurrentRead(generation)) {
                return null;
            }
            if (next.compareTo(readPosition) <= 0) {
                return readPosition;
            }
            readPosition = next;
        } finally {
            lock.writeLock().unlock();
        }
        notifyReadPositionUpdated(next);
        return next;
    }

    /** Commit a compaction-service read only if its input position still belongs to this cursor. */
    public boolean tryAdvanceCompactedRead(Object generation, Position expectedReadPosition, Position next,
                                           boolean force, int entries, long bytes) {
        lock.writeLock().lock();
        try {
            if (!isCurrentRead(generation) || readGeneration.slot.get() != null
                    || !readPosition.equals(expectedReadPosition)
                    || (!force && next.compareTo(readPosition) < 0)) {
                return false;
            }
            if (!force && markDeletePosition != null && next.compareTo(markDeletePosition) <= 0) {
                next = ledger.getNextValidPosition(markDeletePosition);
            }
            readPosition = next;
            updateReadStats(entries, bytes);
        } finally {
            lock.writeLock().unlock();
        }
        notifyReadPositionUpdated(next);
        return true;
    }

    private void notifyReadPositionUpdated(Position position) {
        try {
            ledger.onCursorReadPositionUpdated(this, position);
        } catch (RuntimeException error) {
            // The position has moved. The entries must still reach the reader, including a partial batch.
            log.warn().attr("readPosition", position).exception(error).log("Failed to update the cursor cache");
        }
    }

    /**
     * Manually acknowledge all entries in the lost ledger.
     * - Since this is an uncommon event, we focus on maintainability. So we do not modify
     *   {@link #individualDeletedMessages} and {@link #batchDeletedIndexes}, but call
     *   {@link #asyncDelete(Position, AsyncCallbacks.DeleteCallback, Object)}.
     * - This method is valid regardless of the consumer ACK type.
     * - If there is a consumer ack request after this event, it will also work.
     */
    @Override
    public void skipNonRecoverableLedger(long ledgerId) {
        skipNonRecoverableLedger(ledgerId, readGeneration);
    }

    void skipNonRecoverableLedger(long ledgerId, ReadGeneration generation) {
        LedgerInfo ledgerInfo = ledger.getLedgersInfo().get(ledgerId);
        if (ledgerInfo == null) {
            return;
        }
        log.warn()
                .attr("ledgerId", ledgerId)
                .log("Ledger is lost, auto-acknowledging in subscription (autoSkipNonRecoverableData=true)");
        asyncDelete(() -> LongStream.range(0, ledgerInfo.getEntries())
                        .mapToObj(i -> PositionFactory.create(ledgerId, i)).iterator(),
                new AsyncCallbacks.DeleteCallback() {
                    @Override
                    public void deleteComplete(Object ctx) {
                        // ignore.
                    }

                    @Override
                    public void deleteFailed(ManagedLedgerException ex, Object ctx) {
                        // The method internalMarkDelete already handled the failure operation. We only need to
                        // make sure the memory state is updated.
                        // If the broker crashed, the non-recoverable ledger will be detected again.
                    }
                }, null, generation);
    }

    /**
     * Manually acknowledge all entries from startPosition to endPosition.
     * - Since this is an uncommon event, we focus on maintainability. So we do not modify
     *   {@link #individualDeletedMessages} and {@link #batchDeletedIndexes}, but call
     *   {@link #asyncDelete(Iterable, AsyncCallbacks.DeleteCallback, Object)}.
     * - This method is valid regardless of the consumer ACK type.
     * - If there is a consumer ack request after this event, it will also work.
     */
    public void skipNonRecoverableEntries(Position startPosition, Position endPosition) {
        skipNonRecoverableEntries(startPosition, endPosition, readGeneration);
    }

    void skipNonRecoverableEntries(Position startPosition, Position endPosition, ReadGeneration generation) {
        long ledgerId = startPosition.getLedgerId();
        LedgerInfo ledgerInfo = ledger.getLedgersInfo().get(ledgerId);
        if (ledgerInfo == null) {
            return;
        }

        long startEntryId = Math.max(0, startPosition.getEntryId());
        long endEntryId = ledgerId != endPosition.getLedgerId() ? ledgerInfo.getEntries() : endPosition.getEntryId();
        if (startEntryId >= endEntryId) {
            return;
        }

        log.warn()
                .attr("ledgerId", ledgerId)
                .attr("startEntryId", startEntryId)
                .attr("endEntryId", endEntryId)
                .log("Entries are lost, auto-acknowledging in subscription (autoSkipNonRecoverableData=true)");
        AtomicLong skippedEntries = new AtomicLong();
        asyncDelete(() -> LongStream.range(startEntryId, endEntryId)
                        .mapToObj(i -> {
                            Position position = PositionFactory.create(ledgerId, i);
                            // asyncDelete consumes this iterator while holding the cursor write lock.
                            if (!internalIsMessageDeleted(position)) {
                                skippedEntries.incrementAndGet();
                            }
                            return position;
                        }).iterator(),
                new AsyncCallbacks.DeleteCallback() {
                    @Override
                    public void deleteComplete(Object ctx) {
                        // ignore.
                    }

                    @Override
                    public void deleteFailed(ManagedLedgerException ex, Object ctx) {
                        // The method internalMarkDelete already handled the failure operation. We only need to
                        // make sure the memory state is updated.
                        // If the broker crashed, the non-recoverable ledger will be detected again.
                    }
                }, null, generation);
        if (skippedEntries.get() > 0 && ledger.getConfig().getNonRecoverableDataMetricsCallback() != null) {
            ledger.getConfig().getNonRecoverableDataMetricsCallback()
                    .onSkipNonRecoverableEntries(skippedEntries.get());
        }
    }

    // //////////////////////////////////////////////////

    void startCreatingNewMetadataLedger() {
        Runnable afterUnlock;
        synchronized (pendingMarkDeleteOps) {
            afterUnlock = beginLedgerSwitch();
        }
        if (afterUnlock != null) {
            afterUnlock.run();
        }
    }

    // Called under pendingMarkDeleteOps. Start creation after unlocking or let the last outstanding write start it.
    private @Nullable Runnable beginLedgerSwitch() {
        State oldState = changeStateIfNotClosed(State.SwitchingLedger);
        if (oldState == State.SwitchingLedger || oldState.isClosed()) {
            return null;
        }
        ledgerSwitchFuture = new CompletableFuture<>();
        if (PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER.get(this) == 0) {
            ledgerSwitchPhase = LedgerSwitchPhase.CREATING_LEDGER;
            return this::createNewMetadataLedger;
        }
        ledgerSwitchPhase = LedgerSwitchPhase.WAITING_FOR_PENDING_WRITES;
        return null;
    }

    void createNewMetadataLedger() {
        createNewMetadataLedger(new VoidCallback() {
            @Override
            public void operationComplete() {
                finishLedgerSwitch(null);
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                log.error().attr("error", exception).log("Metadata ledger creation failed");
                finishLedgerSwitch(exception);
            }

            private void finishLedgerSwitch(@Nullable ManagedLedgerException failure) {
                CompletableFuture<Void> completedSwitch = null;
                Runnable afterUnlock;
                synchronized (pendingMarkDeleteOps) {
                    CompletableFuture<Void> switchFuture = ledgerSwitchFuture;
                    if (failure != null) {
                        changeStateIfNotClosed(State.NoLedger);
                    }
                    // Only a BookKeeper failure allows a metadata fallback on a live cursor.
                    if (failure != null && (failure instanceof MetaStoreException || state.isClosed())) {
                        List<MarkDeleteEntry> failed = drainPendingMarkDeletes();
                        if (!failed.isEmpty()) {
                            // A close waiting on this switch also needs the dropped checkpoint.
                            retainDroppedMarkDeletes(failed);
                            // An individual ACK can be the only queued write and has no flush callback to retry it.
                            isDirty = true;
                        }
                        afterUnlock = () -> notifyMarkDeleteCallbacks(failed, failure);
                    } else {
                        afterUnlock = flushPendingMarkDeletes();
                    }
                    // An inline completion can already have started another switch.
                    if (ledgerSwitchFuture == switchFuture) {
                        if (failure == null) {
                            changeStateIfNotClosed(State.Open);
                        }
                        ledgerSwitchPhase = LedgerSwitchPhase.DRAINING_QUEUED_WRITES;
                        if (PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER.get(ManagedCursorImpl.this) == 0) {
                            completedSwitch = switchFuture;
                        }
                    }
                }
                if (afterUnlock != null) {
                    afterUnlock.run();
                }
                completeLedgerSwitch(completedSwitch);
            }
        });
    }

    // Called under pendingMarkDeleteOps. A queued mark-delete has already moved markDeletePosition, but only
    // internalMarkDelete records it in lastMarkDeleteEntry, which is what flush() and close persist.
    private void retainDroppedMarkDeletes(List<MarkDeleteEntry> dropped) {
        if (isCompactionCursor()) {
            // The compactor deletes its new compacted ledger when this acknowledgment fails, so keep the checkpoint
            // that references the previous one.
            return;
        }
        for (MarkDeleteEntry entry : dropped) {
            // A dropped reset has failed. A reset that completed can leave entries queued ahead of the live cursor.
            if (!entry.resetsCursor && !coveredByReset(entry)
                    && entry.positionForPersistence().compareTo(markDeletePosition) <= 0) {
                advanceCheckpoint(entry.forPersistence());
            }
        }
    }

    // Called under pendingMarkDeleteOps. A write already submitted to storage is no longer in this queue.
    private List<MarkDeleteEntry> drainPendingMarkDeletes() {
        if (pendingMarkDeleteOps.isEmpty()) {
            return Collections.emptyList();
        }
        List<MarkDeleteEntry> entries = new ArrayList<>(pendingMarkDeleteOps);
        pendingMarkDeleteOps.clear();
        return entries;
    }

    void failPendingMarkDeletesOnDelete() {
        WaitingRead waiting = waitingReadOp;
        if (waiting != null && waiting != WAITING_READ_FOR_CLOSED_CURSOR) {
            failWaitingRead(waiting, new CursorAlreadyClosedException("Cursor is being deleted"));
        }
        // Unlike a graceful close, deletion does not wait for a ledger switch to persist queued writes.
        List<MarkDeleteEntry> entries;
        synchronized (pendingMarkDeleteOps) {
            entries = drainPendingMarkDeletes();
        }
        failUnsubmittedMarkDeletes(entries);
    }

    private void failUnsubmittedMarkDeletes(List<MarkDeleteEntry> entries) {
        if (!entries.isEmpty()) {
            notifyMarkDeleteCallbacks(entries,
                    new CursorAlreadyClosedException("Cursor closed before write submission"));
        }
    }

    private void notifyMarkDeleteCallbacks(List<MarkDeleteEntry> entries, @Nullable ManagedLedgerException failure) {
        for (MarkDeleteEntry entry : entries) {
            entry.notifyCallback(failure);
        }
    }

    // Called under pendingMarkDeleteOps. Alignment changes the generation before the reset callback
    // runs. The last read may finish in that window and drain the queue before finishReset does.
    private List<MarkDeleteEntry> removeCoveredMarkDeletes() {
        List<MarkDeleteEntry> covered = new ArrayList<>();
        pendingMarkDeleteOps.removeIf(entry -> {
            if (!coveredByReset(entry)) {
                return false;
            }
            covered.add(entry);
            return true;
        });
        return covered;
    }

    private @Nullable Runnable flushPendingMarkDeletes() {
        if (pendingMarkDeleteOps.isEmpty() || resetWriteInProgress()) {
            return null;
        }
        List<MarkDeleteEntry> covered = activeReset == null ? Collections.emptyList() : removeCoveredMarkDeletes();
        Runnable afterUnlock = submitPendingMarkDeletes();
        if (covered.isEmpty()) {
            return afterUnlock;
        }
        return () -> {
            notifyMarkDeleteCallbacks(covered, null);
            if (afterUnlock != null) {
                afterUnlock.run();
            }
        };
    }

    private @Nullable Runnable submitPendingMarkDeletes() {
        if (pendingMarkDeleteOps.isEmpty()) {
            return null;
        }
        // ACKs can reach the queue out of position order. At equal positions the latest properties win.
        MarkDeleteEntry reset = null;
        MarkDeleteEntry latest = null;
        for (MarkDeleteEntry entry : pendingMarkDeleteOps) {
            if (entry.resetsCursor) {
                reset = entry;
            } else if (latest == null) {
                latest = entry;
            } else if (latest.positionForPersistence().compareTo(entry.positionForPersistence()) <= 0) {
                // A queued reset can separate an implicit ACK from the last explicit property update.
                latest = entry.withLatestProperties(latest);
            } else {
                latest = latest.withLatestProperties(entry);
            }
        }
        // Reset replaces the ACK state on success. On failure retry the same ordinary checkpoint that
        // would have been submitted without the reset, including any now fully acknowledged batches.
        if (reset != null && latest != null) {
            advanceCheckpoint(new MarkDeleteEntry(latest.positionForPersistence(), latest.properties,
                    latest.propertiesPosition, latest.propertiesOrder, null, null, null));
            isDirty = true;
        }
        MarkDeleteEntry entryToPersist = reset != null ? reset
                : latest.forPersistence().withLatestProperties(lastMarkDeleteEntry);
        entryToPersist.callbackGroup = drainPendingMarkDeletes();
        return internalMarkDelete(entryToPersist);
    }

    void createNewMetadataLedger(final VoidCallback callback) {
        ledger.mbean.startCursorLedgerCreateOp();
        doCreateNewMetadataLedger().whenComplete((newLedgerHandle, error) -> {
            ledger.mbean.endCursorLedgerCreateOp();
            if (error != null) {
                callback.operationFailed(createManagedLedgerException(error));
                return;
            }
            if (newLedgerHandle == null) {
                callback.operationFailed(
                        new ManagedLedgerException("Cursor ledger creation completed without a handle"));
                return;
            }
            // Select the seed and capture its ACK state before a concurrent advance can retire ranges
            // covered by a newer checkpoint. Release the cursor lock before submitting any I/O.
            MarkDeleteEntry mdEntry;
            byte[] data;
            long lastActiveToPersist = lastActive;
            lock.writeLock().lock();
            try {
                mdEntry = lastMarkDeleteEntry.forPersistence();
                data = serializePositionInfo(mdEntry, lastActiveToPersist, null);
            } finally {
                lock.writeLock().unlock();
            }
            appendPositionToLedger(newLedgerHandle, mdEntry, new VoidCallback() {
                @Override
                public void operationComplete() {
                    log.debug().attr("position", mdEntry.newPosition).log("Persisted position");
                    switchToNewLedger(newLedgerHandle, mdEntry, callback);
                }

                @Override
                public void operationFailed(ManagedLedgerException exception) {
                    log.warn().attr("position", mdEntry.newPosition).log("Failed to persist position");

                    deleteLedgerAsync(newLedgerHandle);
                    callback.operationFailed(exception);
                }
            }, false, lastActiveToPersist, data);
        });
    }

    private CompletableFuture<LedgerHandle> doCreateNewMetadataLedger() {
        CompletableFuture<LedgerHandle> future = new CompletableFuture<>();
        ledger.asyncCreateLedger(bookkeeper, getConfig(), digestType, (rc, lh, ctx) -> {

            if (ledger.checkAndCompleteLedgerOpTask(rc, lh, ctx)) {
                future.completeExceptionally(new ManagedLedgerException(
                        "Cursor ledger creation completed after the operation had already failed"));
                return;
            }

            Runnable completion = () -> {
                if (rc != BKException.Code.OK) {
                    log.warn().attr("errorMessage", BKException.getMessage(rc)).log("Error creating cursor ledger");
                    future.completeExceptionally(new ManagedLedgerException(BKException.getMessage(rc)));
                    return;
                }

                log.debug().attr("ledgerId", lh.getId()).log("Created cursor ledger");
                future.complete(lh);
            };
            try {
                ledger.getExecutor().execute(completion);
            } catch (RejectedExecutionException rejected) {
                // The creation timeout has already been cancelled. Fail the switch before attempting cleanup.
                future.completeExceptionally(new ManagedLedgerException(rejected));
                if (rc == BKException.Code.OK && lh != null) {
                    // The new write handle was never published, so no cursor will close it.
                    FutureUtil.supplySafely(lh::closeAsync).whenComplete((ignored, error) -> asyncDeleteLedger(lh));
                }
            }
        }, LedgerMetadataUtils.buildAdditionalMetadataForCursor(name), log);

        return future;
    }

    private CompletableFuture<Void> deleteLedgerAsync(LedgerHandle ledgerHandle) {
        ledger.mbean.startCursorLedgerDeleteOp();
        CompletableFuture<Void> future = new CompletableFuture<>();
        bookkeeper.asyncDeleteLedger(ledgerHandle.getId(), (int rc, Object ctx) -> {
            future.complete(null);
            ledger.mbean.endCursorLedgerDeleteOp();
            if (rc != BKException.Code.OK) {
                log.warn().attr("ledgerId", ledgerHandle.getId()).log("Failed to delete orphan ledger");
            }
        }, null);
        return future;
    }


    private static List<LongProperty> buildPropertiesMap(Map<String, Long> properties) {
        if (properties.isEmpty()) {
            return Collections.emptyList();
        }

        List<LongProperty> longProperties = new ArrayList<>();
        properties.forEach((name, value) -> {
            LongProperty lp = new LongProperty().setName(name).setValue(value);
            longProperties.add(lp);
        });

        return longProperties;
    }

    private static List<StringProperty> buildStringPropertiesMap(Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            return Collections.emptyList();
        }

        List<StringProperty> stringProperties = new ArrayList<>();
        properties.forEach((name, value) -> {
            StringProperty sp = new StringProperty().setName(name).setValue(value);
            stringProperties.add(sp);
        });

        return stringProperties;
    }

    private List<MessageRange> buildIndividualDeletedMessageRanges(PositionRangeSet ranges) {
        if (ranges.isEmpty()) {
            this.individualDeletedMessagesSerializedSize = 0;
            return Collections.emptyList();
        }

        AtomicInteger acksSerializedSize = new AtomicInteger(0);
        List<MessageRange> rangeList = new ArrayList<>();
        final int maxRanges = getConfig().getMaxUnackedRangesToPersist();
        final MutableBoolean truncated = new MutableBoolean(false);

        ranges.forEachRawRange((lowerKey, lowerValue, upperKey, upperValue) -> {
            if (rangeList.size() >= maxRanges) {
                truncated.setTrue();
                return false;
            }
            MessageRange messageRange = new MessageRange();
            messageRange.setLowerEndpoint()
                    .setLedgerId(lowerKey)
                    .setEntryId(lowerValue);
            messageRange.setUpperEndpoint()
                    .setLedgerId(upperKey)
                    .setEntryId(upperValue);

            acksSerializedSize.addAndGet(messageRange.getSerializedSize());
            rangeList.add(messageRange);

            return true;
        });

        this.individualDeletedMessagesSerializedSize = acksSerializedSize.get();
        individualDeletedMessages.resetDirtyKeys();

        if (truncated.booleanValue()) {
            ledger.getFactory().getOpenTelemetryManagedCursorStats()
                    .incrementPersistUnackedRangesTruncated(this);
            if (lastCursorDataFullyPersistable.compareAndSet(true, false)) {
                int totalRanges = ranges.size();
                log.warn()
                    .attr("totalRanges", totalRanges)
                    .attr("maxRanges", maxRanges)
                    .attr("truncated", totalRanges - rangeList.size())
                    .log("Individually deleted message ranges exceed"
                        + " managedLedgerMaxUnackedRangesToPersist."
                        + " Acknowledged messages beyond this limit are not persisted"
                        + " and will be replayed on broker restart."
                        + " Consider raising managedLedgerMaxUnackedRangesToPersist,"
                        + " verifying managedLedgerPersistIndividualAckAsLongArray=true (the default),"
                        + " and setting managedCursorInfoCompressionType=LZ4 to reduce the persisted size.");
            }
        } else {
            lastCursorDataFullyPersistable.compareAndSet(false, true);
        }

        return rangeList;
    }

    // The live map normally suffices. A lower checkpoint or a truncated range list can still
    // need a previous partial ACK that has since become a whole-entry ACK.
    private Map<Position, BitSet> batchAcksForPersistence(Position position, PositionRangeSet ranges,
                                                         List<MessageRange> messages, boolean packed) {
        if (batchDeletedIndexes == null) {
            return Collections.emptyMap();
        }
        var live = batchDeletedIndexes.tailMap(position, false);
        int count = reusablePositionInfo.getBatchedEntryDeletionIndexInfosCount();
        if (count == 0 || (position.compareTo(markDeletePosition) >= 0
                && (packed || messages.size() < getConfig().getMaxUnackedRangesToPersist()))) {
            return live;
        }
        var indexes = new TreeMap<Position, BitSet>();
        // Packed ranges are all-or-nothing. Explicit ranges can be truncated, so a whole-entry
        // ACK supersedes its old bitmap only if the range is actually in this checkpoint.
        var last = messages.isEmpty() ? null : messages.get(messages.size() - 1).getUpperEndpoint();
        for (int i = 0; i < count; i++) {
            var previous = reusablePositionInfo.getBatchedEntryDeletionIndexInfoAt(i);
            var key = previous.getPosition();
            if (position.compareTo(key.getLedgerId(), key.getEntryId()) >= 0 || previous.getDeleteSetsCount() == 0
                    || !internalIsMessageDeleted(key.getLedgerId(), key.getEntryId())) {
                continue;
            }
            Position batch = PositionFactory.create(key.getLedgerId(), key.getEntryId());
            if (batchDeletedIndexes.containsKey(batch)) {
                // The retained bitmap can include ACKs newer than the last encoding.
                continue;
            }
            if ((packed || (last != null && batch.compareTo(last.getLedgerId(), last.getEntryId()) <= 0))
                    && ranges.contains(batch.getLedgerId(), batch.getEntryId())) {
                continue;
            }
            indexes.put(batch, decodeBatchAck(previous));
        }
        if (indexes.isEmpty()) {
            return live;
        }
        int limit = getConfig().getMaxBatchDeletedIndexToPersist();
        int copied = 0;
        for (var entry : live.entrySet()) {
            indexes.put(entry.getKey(), entry.getValue());
            if (++copied > limit) {
                break;
            }
        }
        return indexes;
    }

    private List<BatchedEntryDeletionIndexInfo> buildBatchEntryDeletionIndexInfoList(Map<Position, BitSet> indexes) {
        if (indexes.isEmpty()) {
            return Collections.emptyList();
        }
        List<BatchedEntryDeletionIndexInfo> result = new ArrayList<>();
        final var iterator = indexes.entrySet().iterator();
        int maxIndexes = getConfig().getMaxBatchDeletedIndexToPersist();
        while (iterator.hasNext() && result.size() < maxIndexes) {
            final var entry = iterator.next();
            BatchedEntryDeletionIndexInfo batchDeletedIndexInfo = new BatchedEntryDeletionIndexInfo();
            batchDeletedIndexInfo.setPosition()
                    .setLedgerId(entry.getKey().getLedgerId())
                    .setEntryId(entry.getKey().getEntryId());
            long[] array = entry.getValue().toLongArray();
            for (long l : array) {
                batchDeletedIndexInfo.addDeleteSet(l);
            }
            result.add(batchDeletedIndexInfo);
        }

        if (iterator.hasNext()) {
            ledger.getFactory().getOpenTelemetryManagedCursorStats()
                    .incrementPersistBatchDeletedIndexesTruncated(this);
            if (lastBatchDeletedIndexFullyPersistable.compareAndSet(true, false)) {
                int totalIndexes = indexes.size();
                log.warn()
                    .attr("totalIndexes", totalIndexes)
                    .attr("maxIndexes", maxIndexes)
                    .attr("truncated", totalIndexes - result.size())
                    .log("Batch deleted indexes exceed"
                        + " managedLedgerMaxBatchDeletedIndexToPersist."
                        + " Partially acknowledged batch messages beyond this limit are not persisted"
                        + " and will be replayed on broker restart."
                        + " Consider raising managedLedgerMaxBatchDeletedIndexToPersist"
                        + " and setting managedCursorInfoCompressionType=LZ4 to reduce the persisted size.");
            }
        } else {
            lastBatchDeletedIndexFullyPersistable.compareAndSet(false, true);
        }

        return result;
    }

    private record AckSnapshot(List<BatchedEntryDeletionIndexInfo> batches, List<MessageRange> messages,
                               Map<Long, long[]> bitmaps) {
    }

    // Called with the cursor write lock held. Ranges and indexes must agree since a whole-entry
    // ACK can replace a partial bitmap with a range. No storage call is made under the cursor lock.
    private AckSnapshot snapshotAcknowledgments(Position position, @Nullable ResetAckStateSnapshot reset,
                                                 boolean allowBitmaps) {
        if (reset != null) {
            return new AckSnapshot(buildBatchEntryDeletionIndexInfoList(reset.batchDeletedIndexes),
                    Collections.emptyList(), Collections.emptyMap());
        }
        PositionRangeSet ranges = individualAcksForPersistence(position);
        Map<Long, long[]> bitmaps = Collections.emptyMap();
        if (allowBitmaps && !ranges.isEmpty()) {
            try {
                bitmaps = ranges.toRanges(getConfig().getMaxUnackedRangesToPersist());
            } catch (Exception e) {
                log.warn().exception(e).log("Failed to serialize individualDeletedMessages");
            }
        }
        List<MessageRange> messages = bitmaps.isEmpty()
                ? buildIndividualDeletedMessageRanges(ranges) : Collections.emptyList();
        var batches = buildBatchEntryDeletionIndexInfoList(
                batchAcksForPersistence(position, ranges, messages, !bitmaps.isEmpty()));
        return new AckSnapshot(batches, messages, bitmaps);
    }

    // Capture the ACKs and replace the previous serialized state in the same critical section.
    // A failed reset must leave the previous checkpoint available for retry.
    private byte[] serializePositionInfo(MarkDeleteEntry mdEntry, long lastActiveToPersist,
                                         ResetAckStateSnapshot resetAckStateSnapshot) {
        Position position = mdEntry.newPosition;
        List<LongProperty> propertiesList = buildPropertiesMap(mdEntry.properties);
        lock.writeLock().lock();
        try {
            AckSnapshot acks = snapshotAcknowledgments(position, resetAckStateSnapshot,
                    getConfig().isPersistIndividualAckAsLongArray());
            PositionInfo pi = resetAckStateSnapshot == null
                    ? reusablePositionInfo.clear() : resetAckStateSnapshot.positionInfo;
            pi.setLedgerId(position.getLedgerId())
                    .setEntryId(position.getEntryId())
                    .addAllBatchedEntryDeletionIndexInfos(acks.batches())
                    .addAllProperties(propertiesList);
            if (position.isAcknowledgedLedgerBoundary()) {
                pi.setAcknowledgedLedgerBoundary(true);
            }
            if (lastActiveToPersist < 0) {
                pi.setIdleSince(-lastActiveToPersist);
            }
            if (!acks.bitmaps().isEmpty()) {
                addIndividualDeletedMessageRanges(pi, acks.bitmaps());
            } else {
                pi.addAllIndividualDeletedMessages(acks.messages());
            }
            return pi.toByteArray();
        } finally {
            lock.writeLock().unlock();
        }
    }

    void persistPositionToLedger(final LedgerHandle lh, MarkDeleteEntry mdEntry, final VoidCallback callback,
                                 boolean ignoreClosedStateAfterFailure) {
        persistPositionToLedger(lh, mdEntry, callback, ignoreClosedStateAfterFailure, null);
    }

    private void persistPositionToLedger(final LedgerHandle lh, MarkDeleteEntry mdEntry, final VoidCallback callback,
                                         boolean ignoreClosedStateAfterFailure,
                                         ResetAckStateSnapshot resetAckStateSnapshot) {
        requireNonNull(lh);
        long lastActiveToPersist = lastActive;
        byte[] data = serializePositionInfo(mdEntry, lastActiveToPersist, resetAckStateSnapshot);
        appendPositionToLedger(lh, mdEntry, callback, ignoreClosedStateAfterFailure, lastActiveToPersist, data);
    }

    private void appendPositionToLedger(LedgerHandle lh, MarkDeleteEntry mdEntry, VoidCallback callback,
                                        boolean ignoreClosedStateAfterFailure, long lastActiveToPersist, byte[] data) {
        Position position = mdEntry.newPosition;
        log.debug().attr("ledgerId", lh.getId()).attr("position", position).log("Appending to cursor ledger");
        lh.asyncAddEntry(data, (rc, lh1, entryId, ctx) -> {
            if (rc == BKException.Code.OK) {
                log.debug()
                        .attr("position", position)
                        .attr("ledgerId", lh1.getId())
                        .log("Updated position in meta-ledger");

                rolloverLedgerIfNeeded(lh1);

                mbean.persistToLedger(true);
                mbean.addWriteCursorLedgerSize(data.length);
                updateIdlePersisted(lastActiveToPersist);
                callback.operationComplete();
            } else {
                // If we've had a write error, the ledger will be automatically closed, we need to create a new one,
                // in the meantime the mark-delete will be queued.
                // Do this before checking for a close: a close that starts later finds NoLedger and waits for the
                // write to the metadata store below.
                STATE_UPDATER.compareAndSet(ManagedCursorImpl.this, State.Open, State.NoLedger);
                if (!ignoreClosedStateAfterFailure && state.isClosed()) {
                    // After closed the cursor, the in-progress persistence task will get a
                    // BKException.Code.LedgerClosedException.
                    callback.operationFailed(new CursorAlreadyClosedException(String.format("%s %s skipped this"
                            + " persistence, because the cursor already closed", ledger.getName(), name)));
                    return;
                }
                log.warn()
                        .attr("position", position)
                        .attr("ledgerId", lh1.getId())
                        .attr("errorMessage", BKException.getMessage(rc))
                        .log("Error updating position in meta-ledger");
                // A seed must exist in the candidate ledger before we can publish it. A metadata
                // fallback would falsely report that the new ledger contains a readable checkpoint.
                if (lh != cursorLedger) {
                    callback.operationFailed(createManagedLedgerException(rc));
                    return;
                }

                // A later ACK may have consumed ranges or batch indexes needed by this checkpoint.
                PositionInfo submitted;
                try {
                    submitted = submittedAcknowledgments(data);
                } catch (RuntimeException e) {
                    callback.operationFailed(getManagedLedgerException(e));
                    return;
                }
                persistPositionToMetaStore(mdEntry, callback, submitted);
            }
        }, null);
    }

    public boolean periodicRollover() {
        LedgerHandle lh = cursorLedger;
        if (state == State.Open && lh != null && lh.getLength() > 0) {
            boolean triggered = rolloverLedgerIfNeeded(lh);
            if (triggered) {
                log.info().attr("length", lh.getLength()).log("Periodic rollover triggered");
            } else {
                log.debug().attr("length", lh.getLength()).log("Periodic rollover skipped");

            }
            return triggered;
        }
        return false;
    }

    boolean rolloverLedgerIfNeeded(LedgerHandle lh1) {
        if (shouldCloseLedger(lh1)) {
            log.debug("Need to create new metadata ledger");
            startCreatingNewMetadataLedger();
            return true;
        }
        return false;
    }

    private void persistPositionToMetaStore(MarkDeleteEntry mdEntry, final VoidCallback callback,
                                            @Nullable PositionInfo submitted) {
        final Position newPosition = mdEntry.newPosition;
        STATE_UPDATER.compareAndSet(ManagedCursorImpl.this, State.Open, State.NoLedger);
        mbean.persistToLedger(false);
        // Before giving up, try to persist the position in the metadata store
        persistPositionMetaStore(-1, newPosition, mdEntry.properties, new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat stat) {
                log.debug()
                        .attr("position", newPosition)
                        .log("Updated cursor in meta store after previous failure in ledger");
                mbean.persistToZookeeper(true);
                callback.operationComplete();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                log.warn()
                        .attr("errorMessage", e.getMessage())
                        .log("Failed to update cursor in meta store after previous failure in ledger");
                mbean.persistToZookeeper(false);
                callback.operationFailed(createManagedLedgerException(e));
            }
        }, true, submitted);
    }

    boolean shouldCloseLedger(LedgerHandle lh) {
        long now = clock.millis();
        // Rounded up, so small limits (below 20) are not changed by the jitter
        long maximumLedgerRolloverEntries = (long)
                Math.ceil(getConfig().getMetadataMaxEntriesPerLedger() * rolloverEntriesJitter);
        long maximumLedgerRolloverTimeMs = (long)
                (getConfig().getLedgerRolloverTimeout() * 1000L * rolloverTimeJitter);
        if (ledger.getFactory().isMetadataServiceAvailable()
                && (lh.getLastAddConfirmed() >= maximumLedgerRolloverEntries
                || lastLedgerSwitchTimestamp < (now - maximumLedgerRolloverTimeMs))
                && !state.isClosed()) {
            // It's safe to modify the timestamp since this method will be only called from a callback, implying that
            // calls will be serialized on one single thread
            lastLedgerSwitchTimestamp = now;
            return true;
        } else {
            return false;
        }
    }

    private void recordPublishedSeed(Position position) {
        lock.writeLock().lock();
        try {
            if (persistentMarkDeletePosition != null && position.compareTo(persistentMarkDeletePosition) <= 0) {
                return;
            }
            recordPersistedPosition(position);
        } finally {
            lock.writeLock().unlock();
        }
        notifyMarkDeletePositionUpdated(position);
    }

    private void switchToNewLedger(final LedgerHandle lh, MarkDeleteEntry checkpoint, final VoidCallback callback) {
        log.debug().attr("ledgerId", lh.getId()).log("Switching to new metadata ledger");
        CursorLedgerPublicationCallback publication = new CursorLedgerPublicationCallback() {
            @Override
            public void published(Stat stat) {
                final LedgerHandle oldLedger;
                final boolean oldLedgerReadOnly;
                final boolean deleted;
                synchronized (ManagedCursorImpl.this) {
                    deleted = cursorMetadataDeleted;
                    oldLedger = cursorLedger;
                    oldLedgerReadOnly = isCursorLedgerReadOnly;
                    if (!deleted) {
                        cursorLedger = lh;
                        isCursorLedgerReadOnly = false;
                    }
                }
                if (deleted) {
                    rejected(new MetaStoreException(
                            new CursorAlreadyClosedException(name + " cursor already deleted")));
                    return;
                }
                log.info()
                        .attr("ledgerId", lh.getId())
                        .attr("markDeletePosition", markDeletePosition)
                        .attr("readPosition", readPosition)
                        .log("Updated cursor with new ledger");
                if (oldLedgerReadOnly && oldLedger != null) {
                    ManagedLedgerImpl.closeReadHandleAsync(oldLedger, log);
                }

                // The seed becomes durable when the metadata points to this ledger. Record it before
                // the completion callback drains older ACKs that could overwrite it.
                recordPublishedSeed(checkpoint.newPosition);
                callback.operationComplete();

                asyncDeleteLedger(oldLedger);
            }

            @Override
            public void rejected(MetaStoreException e) {
                log.warn().exception(e).attr("ledgerId", lh.getId()).log("Failed to publish new cursor ledger");
                // The cursor z-node does not reference the new ledger, so delete it to prevent a leak.
                deleteLedgerAsync(lh).thenRun(() -> callback.operationFailed(e));
            }

            @Override
            public void uncertain(MetaStoreException e, long expectedVersion) {
                log.warn().exceptionMessage(e).attr("ledgerId", lh.getId()).attr("expectedVersion", expectedVersion)
                        .log("Failed to publish new cursor ledger, retaining it because the publication may have"
                                + " committed");
                // Close our handle, but keep the ledger until the cursor z-node moves past the expected version
                // without referencing it.
                lh.asyncClose((rc, handle, context) -> {
                    retainCursorLedger(lh, expectedVersion);
                    callback.operationFailed(e);
                }, null);
            }
        };
        resolveCursorNodeIdentity(publication, () -> publishCursorLedger(lh.getId(), checkpoint.newPosition,
                checkpoint.properties, publication));
    }

    /**
     * ZooKeeper does not report the creation timestamp of a node that it has just created. Reconciling a failed
     * publication needs that timestamp to recognize the cursor node, so learn it before publishing: use the native
     * Stat while the node still holds this cursor's version and content, or else refresh to it after an ownership
     * check, as a version conflict does. Otherwise, the publication fails before writing anything.
     */
    private void resolveCursorNodeIdentity(CursorLedgerPublicationCallback publication, Runnable publish) {
        Stat localStat = cursorLedgerStat;
        ManagedCursorInfo localInfo = managedCursorInfo;
        if (localStat == null || localStat.getCreationTimestamp() > 0) {
            publish.run();
            return;
        }
        ledger.getStore().asyncGetCursorInfo(ledger.getName(), name, new MetaStoreCallback<>() {
            @Override
            public void operationComplete(ManagedCursorInfo info, Stat stat) {
                boolean sameVersion = stat.getVersion() == localStat.getVersion()
                        && Arrays.equals(localInfo.toByteArray(), info.toByteArray());
                CompletableFuture<Boolean> usable = sameVersion || ledger.mlOwnershipChecker == null
                        ? CompletableFuture.completedFuture(sameVersion)
                        : FutureUtil.supplySafely(ledger.mlOwnershipChecker);
                usable.whenComplete((canUse, error) -> {
                    Runnable completion = () -> {
                        // Check this first: a concurrent change of the local Stat does not make the cursor the owner.
                        if (error != null || !Boolean.TRUE.equals(canUse)) {
                            publication.rejected(new MetaStoreException.BadVersionException(
                                    "Cursor metadata changed since this cursor last wrote it"));
                            return;
                        }
                        if (!state.isClosed()) {
                            updateCursorLedgerStat(info, stat, localStat);
                        }
                        publish.run();
                    };
                    try {
                        ledger.getExecutor().execute(completion);
                    } catch (RejectedExecutionException rejected) {
                        publication.rejected(new MetaStoreException(rejected));
                    }
                });
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                publication.rejected(e);
            }
        });
    }

    @VisibleForTesting
    void notifyEntriesAvailable() {
        notifyEntriesAvailable(waitingReadOp);
    }

    void notifyEntriesAvailable(WaitingRead waitingRead) {
        if (waitingRead == null || waitingRead == WAITING_READ_FOR_CLOSED_CURSOR || waitingReadOp != waitingRead) {
            return;
        }
        try {
            // A publication may have woken a cursor whose old registration has since been replaced,
            // or an ACK may already have passed the published entry. Re-arm before the second check.
            if (!ledger.isTerminationComplete() && !hasMoreEntries() && !isClosed()) {
                ledger.addWaitingCursor(this);
                if (!ledger.isTerminationComplete() && !hasMoreEntries()) {
                    return;
                }
            }
        } catch (Throwable error) {
            failWaitingRead(waitingRead, getManagedLedgerException(error));
            return;
        }
        if (WAITING_READ_OP_UPDATER.compareAndSet(this, waitingRead, null)) {
            dispatchWaitingRead(waitingRead.op);
        }
    }

    void asyncCloseCursorLedger(final AsyncCallbacks.CloseCallback callback, final Object ctx) {
        LedgerHandle lh = cursorLedger;
        ledger.mbean.startCursorLedgerCloseOp();
        log.info().attr("ledgerId", lh.getId()).log("Closing metadata ledger");
        lh.asyncClose(new CloseCallback() {
            @Override
            public void closeComplete(int rc, LedgerHandle lh, Object ctx) {
                ledger.mbean.endCursorLedgerCloseOp();
                if (rc == BKException.Code.OK) {
                    log.info().attr("ledgerId", cursorLedger.getId()).log("Closed cursor-ledger");
                    callback.closeComplete(ctx);
                } else {
                    log.warn()
                            .attr("ledgerId", cursorLedger.getId())
                            .attr("errorMessage", BKException.getMessage(rc))
                            .log("Failed to close cursor-ledger");
                    callback.closeFailed(createManagedLedgerException(rc), ctx);
                }
            }
        }, ctx);
    }

    private void decrementPendingMarkDeleteCount(MarkDeleteEntry completed) {
        boolean createLedger = false;
        CompletableFuture<Void> completedSwitch = null;
        CompletableFuture<Void> finished = null;
        List<MarkDeleteEntry> failedMarkDeletes = Collections.emptyList();
        synchronized (pendingMarkDeleteOps) {
            if (inProgressMarkDelete == completed) {
                inProgressMarkDelete = null;
                INPROGRESS_MARKDELETE_PERSIST_POSITION_UPDATER.set(this, null);
            }
            int remaining = PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER.decrementAndGet(this);
            if (remaining == 0) {
                finished = submittedMarkDeletesFinished;
            }
            if (remaining == 0 && !ledgerSwitchFuture.isDone()) {
                switch (ledgerSwitchPhase) {
                case WAITING_FOR_PENDING_WRITES:
                    if (state == State.SwitchingLedger || state == State.Closing) {
                        // A metadata ledger switch was pending and can start now that all writes to the old ledger
                        // have completed. Closing owns the switch it started waiting for.
                        ledgerSwitchPhase = LedgerSwitchPhase.CREATING_LEDGER;
                        createLedger = true;
                    } else {
                        failedMarkDeletes = drainPendingMarkDeletes();
                        // Don't leave the abandoned switch as pending: its future is only completed below.
                        ledgerSwitchPhase = LedgerSwitchPhase.DRAINING_QUEUED_WRITES;
                        completedSwitch = ledgerSwitchFuture;
                    }
                    break;
                case CREATING_LEDGER:
                    // The creation callback will advance the phase and complete the switch when it is safe.
                    break;
                case DRAINING_QUEUED_WRITES:
                    completedSwitch = ledgerSwitchFuture;
                    break;
                default:
                    throw new IllegalStateException("Unknown ledger switch phase " + ledgerSwitchPhase);
                }
            }
        }
        failUnsubmittedMarkDeletes(failedMarkDeletes);
        if (createLedger) {
            createNewMetadataLedger();
        }
        completeLedgerSwitch(completedSwitch);
        if (finished != null) {
            finished.complete(null);
        }
    }

    private void completeLedgerSwitch(CompletableFuture<Void> completedSwitch) {
        if (completedSwitch != null) {
            completedSwitch.complete(null);
        }
    }

    // Count each dispatched operation once, including each scan batch but excluding waits and continuations.
    void readOperationStarted() {
        PENDING_READ_OPS_UPDATER.incrementAndGet(this);
    }

    // Called under pendingMarkDeleteOps after the last read or reset releases the queue.
    private @Nullable Runnable resumePendingMarkDeletes() {
        if (state == State.Open) {
            return flushPendingMarkDeletes();
        }
        if (state == State.NoLedger && !pendingMarkDeleteOps.isEmpty() && !resetWriteInProgress()) {
            return beginLedgerSwitch();
        }
        return null;
    }

    void readOperationCompleted() {
        if (PENDING_READ_OPS_UPDATER.decrementAndGet(this) == 0) {
            Runnable afterUnlock = null;
            synchronized (pendingMarkDeleteOps) {
                if (state == State.Open || state == State.NoLedger) {
                    afterUnlock = resumePendingMarkDeletes();
                } else if (state == State.Deleting) {
                    // The read can finish before the metadata store answers the delete. Whichever
                    // completes first takes the queue, so each callback is notified only once.
                    List<MarkDeleteEntry> failedMarkDeletes = drainPendingMarkDeletes();
                    afterUnlock = () -> failUnsubmittedMarkDeletes(failedMarkDeletes);
                } else if (PENDING_MARK_DELETED_SUBMITTED_COUNT_UPDATER.get(this) != 0) {
                    log.info()
                            .log("Read operation completed and cursor was closed,"
                                    + " need to call any queued cursor close");
                }
            }
            if (afterUnlock != null) {
                afterUnlock.run();
            }
        }
    }

    private synchronized boolean hasWritableCursorLedger() {
        return cursorLedger != null && !isCursorLedgerReadOnly;
    }

    /** Releases the local recovery handle without touching cursor metadata or deleting its ledger. */
    void closeReadOnlyCursorLedger() {
        final LedgerHandle lh;
        synchronized (this) {
            lh = isCursorLedgerReadOnly ? cursorLedger : null;
        }
        if (lh != null) {
            ManagedLedgerImpl.closeReadHandleAsync(lh, log);
        }
    }

    void asyncDeleteLedger(final LedgerHandle lh) {
        if (lh != null) {
            asyncDeleteLedger(lh.getId(), DEFAULT_LEDGER_DELETE_RETRIES);
        }
    }

    private void asyncDeleteLedger(final long ledgerId, int retry) {
        if (retry <= 0) {
            log.warn().attr("ledgerId", ledgerId).log("Failed to delete cursor ledger after retries");
            return;
        }

        ledger.mbean.startCursorLedgerDeleteOp();
        bookkeeper.asyncDeleteLedger(ledgerId, (rc, ctx) -> {
            ledger.mbean.endCursorLedgerDeleteOp();
            if (rc != BKException.Code.OK) {
                log.warn()
                        .attr("ledgerId", ledgerId)
                        .attr("errorMessage", BKException.getMessage(rc))
                        .log("Failed to delete cursor ledger");
                if (!isNoSuchLedgerExistsException(rc)) {
                    scheduleCursorLedgerDeleteRetry(ledgerId, () -> asyncDeleteLedger(ledgerId, retry - 1));
                }
                return;
            } else {
                log.info().attr("ledgerId", ledgerId).log("Successfully closed and deleted cursor ledger");
            }
        }, null);
    }

    private void scheduleCursorLedgerDeleteRetry(long ledgerId, Runnable retry) {
        try {
            ledger.getScheduledExecutor().schedule(retry, DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC, TimeUnit.SECONDS);
        } catch (RejectedExecutionException e) {
            // A closed BookKeeper client calls back inline. A stopped scheduler must not interrupt cursor deletion.
            log.debug().attr("ledgerId", ledgerId).exception(e).log("Cursor ledger deletion retry rejected");
        }
    }

    void asyncDeleteCursorLedger() {
        // A successful removal can overtake the PUT callback during shutdown. Either cleanup sees
        // the installed handle, or the late publication must discard its own candidate.
        synchronized (this) {
            cursorMetadataDeleted = true;
        }
        closeReadOnlyCursorLedger();
        // The cursor z-node has been removed, so it cannot reference a retained ledger anymore.
        deleteRetainedCursorLedgers();
        asyncDeleteCursorLedger(DEFAULT_LEDGER_DELETE_RETRIES);
    }

    private void asyncDeleteCursorLedger(int retry) {
        State beforeChangingState = changeStateToDeletingIfNotDeleted();
        if (beforeChangingState == State.Deleted) {
            log.warn().attr("state", beforeChangingState).log("Cursor ledger is already deleted");
            return;
        }

        closeWaitingCursor();

        if (cursorLedger == null) {
            log.warn("There's no cursor ledger available for deletion.");
            state = State.DeletingFailed;
            return;
        }

        if (retry <= 0) {
            log.warn().attr("ledgerId", cursorLedger.getId()).log("Failed to delete cursor ledger after retries");
            state = State.DeletingFailed;
            return;
        }

        ledger.mbean.startCursorLedgerDeleteOp();
        bookkeeper.asyncDeleteLedger(cursorLedger.getId(), (rc, ctx) -> {
            ledger.mbean.endCursorLedgerDeleteOp();
            if (rc == BKException.Code.OK) {
                state = State.Deleted;
                log.info().attr("ledgerId", cursorLedger.getId()).log("Deleted cursor ledger");
            } else {
                log.warn()
                        .attr("ledgerId", cursorLedger.getId())
                        .attr("errorMessage", BKException.getMessage(rc))
                        .log("Failed to delete cursor ledger");
                if (!isNoSuchLedgerExistsException(rc)) {
                    state = State.DeletingFailed;
                    scheduleCursorLedgerDeleteRetry(cursorLedger.getId(), () -> asyncDeleteCursorLedger(retry - 1));
                } else {
                    state = State.Deleted;
                }
            }
        }, null);
    }

    /**
     * Change the state to {@link State#Deleting} if the current state is not {@link State#Deleted}.
     * @return The state before changing.
     */
    State changeStateToDeletingIfNotDeleted() {
        lock.writeLock().lock();
        try {
            // Claim the batch before publishing Deleting, which makes callbacks discard their entries.
            Position pending = readGeneration.beginDeletion();
            State previous = STATE_UPDATER.getAndUpdate(this,
                    current -> current == State.Deleted ? current : State.Deleting);
            if (!previous.isClosed()) {
                // The cursor is inactive. If metadata removal fails, it resumes at the undelivered
                // prefix without repeating previous deliveries or undoing an intervening ACK.
                if (pending != null) {
                    readPosition = pending.compareTo(markDeletePosition) > 0
                            ? pending : ledger.getNextValidPosition(markDeletePosition);
                }
                readGeneration = new ReadGeneration();
            }
            return previous;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Puts the cursor back into service after its metadata could not be removed, because the cursor still exists then.
     * A cursor that was closed before its deletion, or whose managed ledger was closed or fenced in the meantime, stays
     * closed in {@link State#DeletingFailed}.
     *
     * @param stateBeforeDeletion the state of the cursor before it was moved to {@link State#Deleting}
     * @return whether the cursor is in service again
     */
    boolean reopenAfterFailedDeletion(State stateBeforeDeletion) {
        synchronized (pendingMarkDeleteOps) {
            // The managed ledger is marked as closed before it closes its cursors, and closing a cursor takes this
            // lock: the close either finds the cursor in service or has already skipped it. A fenced managed ledger
            // does not serve its cursors again, and closing it does not close them.
            ManagedLedgerImpl.State ledgerState = ledger.getState();
            if (stateBeforeDeletion.isClosed() || ledgerState == ManagedLedgerImpl.State.Closed
                    || ledgerState.isFenced()) {
                state = State.DeletingFailed;
                return false;
            }
            boolean switchingLedger = !ledgerSwitchFuture.isDone()
                    && ledgerSwitchPhase != LedgerSwitchPhase.DRAINING_QUEUED_WRITES;
            // Without a switch in progress, the next mark-delete creates a new cursor ledger, as after a recovery.
            state = switchingLedger ? State.SwitchingLedger : State.NoLedger;
            // Mark-deletes and flushes that failed during the deletion have not been persisted.
            isDirty = true;
            return true;
        }
    }

    /**
     * return BK error codes that are considered not likely to be recoverable.
     */
    public static boolean isBkErrorNotRecoverable(int rc) {
        switch (rc) {
        case Code.NoSuchLedgerExistsException:
        case Code.NoSuchLedgerExistsOnMetadataServerException:
        case Code.ReadException:
        case Code.LedgerRecoveryException:
        case Code.NoSuchEntryException:
            return true;

        default:
            return false;
        }
    }

    /**
     * If we fail to recover the cursor ledger, we want to still open the ML and rollback.
     *
     * @param info
     */
    private Position getRollbackPosition(ManagedCursorInfo info) {
        Position firstPosition = ledger.getFirstPosition();
        Position snapshottedPosition =
                new ImmutablePositionImpl(info.getMarkDeleteLedgerId(), info.getMarkDeleteEntryId(),
                        info.isAcknowledgedLedgerBoundary());
        if (firstPosition == null) {
            // There are no ledgers in the ML, any position is good
            return snapshottedPosition;
        } else if (snapshottedPosition.compareTo(firstPosition) < 0) {
            // The snapshotted position might be pointing to a ledger that was already deleted
            return firstPosition;
        } else {
            return snapshottedPosition;
        }
    }

    // / Expose internal values for debugging purpose
    public int getPendingReadOpsCount() {
        return PENDING_READ_OPS_UPDATER.get(this);
    }

    public long getMessagesConsumedCounter() {
        return messagesConsumedCounter;
    }

    public long getCursorLedger() {
        LedgerHandle lh = cursorLedger;
        return lh != null ? lh.getId() : -1;
    }

    public long getCursorLedgerLastEntry() {
        LedgerHandle lh = cursorLedger;
        return lh != null ? lh.getLastAddConfirmed() : -1;
    }

    public String getIndividuallyDeletedMessages() {
        lock.readLock().lock();
        try {
            return individualDeletedMessages.toString();
        } finally {
            lock.readLock().unlock();
        }
    }

    @VisibleForTesting
    public LongPairRangeSet<Position> getIndividuallyDeletedMessagesSet() {
        return individualDeletedMessages;
    }

    public Position processIndividuallyDeletedMessagesAndGetMarkDeletedPosition(
            LongPairRangeSet.RangeProcessor<Position> processor) {
        final Position mdp;
        lock.readLock().lock();
        try {
            mdp = markDeletePosition;
            individualDeletedMessages.forEach(processor);
        } finally {
            lock.readLock().unlock();
        }
        return mdp;
    }

    @Override
    public boolean isMessageDeleted(Position position) {
        lock.readLock().lock();
        try {
            return internalIsMessageDeleted(position);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Check whether the entry identified by {@code ledgerId} and {@code entryId} has been deleted, without allocating
     * a {@link Position}. Used on the hot read path.
     */
    public boolean isMessageDeleted(long ledgerId, long entryId) {
        lock.readLock().lock();
        try {
            return internalIsMessageDeleted(ledgerId, entryId);
        } finally {
            lock.readLock().unlock();
        }
    }

    // When this method is called while the external has already acquired a write lock or a read lock,
    // it avoids unnecessary lock nesting.
    private boolean internalIsMessageDeleted(Position position) {
        return internalIsMessageDeleted(position.getLedgerId(), position.getEntryId());
    }

    private boolean internalIsMessageDeleted(long ledgerId, long entryId) {
        return markDeletePosition.compareTo(ledgerId, entryId) >= 0
                || individualDeletedMessages.contains(ledgerId, entryId);
    }

    @Override
    public long[] getBatchPositionAckSet(Position position) {
        return activeBatchAckSet(position);
    }

    private long[] activeBatchAckSet(Position position) {
        if (batchDeletedIndexes == null) {
            return null;
        }
        Position mark = markDeletePosition;
        if (mark == null || position.compareTo(mark) <= 0) {
            return null;
        }
        BitSet bitmap = batchDeletedIndexes.get(position);
        return bitmap == null ? null : bitmap.toLongArray();
    }

    /**
     * Checks given position is part of deleted-range and returns next position of upper-end as all the messages are
     * deleted up to that point.
     *
     * @param position
     * @return next available position
     */
    public Position getNextAvailablePosition(Position position) {
        lock.readLock().lock();
        try {
            Range<Position> range = individualDeletedMessages.rangeContaining(position.getLedgerId(),
                    position.getEntryId());
            if (range != null) {
                Position nextPosition = ledger.getNextValidPosition(range.upperEndpoint());
                return (nextPosition != null && nextPosition.compareTo(position) > 0)
                        ? nextPosition : position.getNext();
            }
            return ledger.getNextValidPosition(position);
        } finally {
            lock.readLock().unlock();
        }
    }

    public Position getNextLedgerPosition(long currentLedgerId) {
        Long nextExistingLedger = ledger.getNextValidLedger(currentLedgerId);
        return nextExistingLedger != null ? PositionFactory.create(nextExistingLedger, 0) : null;
    }

    public boolean isIndividuallyDeletedEntriesEmpty() {
        lock.readLock().lock();
        try {
            return individualDeletedMessages.isEmpty();
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getLastLedgerSwitchTimestamp() {
        return lastLedgerSwitchTimestamp;
    }

    public String getState() {
        return state.toString();
    }

    @Override
    public double getThrottleMarkDelete() {
        return this.markDeleteLimiter.getRate();
    }

    @Override
    public void setThrottleMarkDelete(double throttleMarkDelete) {
        if (throttleMarkDelete > 0.0) {
            if (markDeleteLimiter == null) {
                markDeleteLimiter = RateLimiter.create(throttleMarkDelete);
            } else {
                this.markDeleteLimiter.setRate(throttleMarkDelete);
            }
        } else {
            // Disable mark-delete rate limiter
            markDeleteLimiter = null;
        }
    }

    @Override
    public ManagedLedger getManagedLedger() {
        return this.ledger;
    }

    @Override
    public void scheduleReadCallback(Runnable callback, long delay, TimeUnit unit) {
        ledger.getScheduledExecutor().schedule(
                catchingAndLoggingThrowables(() -> ledger.getExecutor().execute(callback)), delay, unit);
    }

    @Override
    public Range<Position> getLastIndividualDeletedRange() {
        lock.readLock().lock();
        try {
            return individualDeletedMessages.lastRange();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public void trimDeletedEntries(List<Entry> entries) {
        entries.removeIf(entry -> {
            boolean isDeleted = isMessageDeleted(entry.getPosition());
            if (isDeleted) {
                entry.release();
            }
            return isDeleted;
        });
    }

    private ManagedCursorImpl cursorImpl() {
        return this;
    }

    @Override
    public long[] getDeletedBatchIndexesAsLongArray(Position position) {
        return activeBatchAckSet(position);
    }

    @Override
    public long[] getDeletedBatchIndexesAsLongArray(long ledgerId, long entryId) {
        // Subclasses may override the position-based lookup, so preserve their virtual dispatch.
        if (getClass() == ManagedCursorImpl.class
                && (batchDeletedIndexes == null || batchDeletedIndexes.isEmpty())) {
            return null;
        }
        return getDeletedBatchIndexesAsLongArray(PositionFactory.create(ledgerId, entryId));
    }

    @Override
    public ManagedCursorMXBean getStats() {
        return this.mbean;
    }

    @Override
    public void updateReadStats(int readEntriesCount, long readEntriesSize) {
        this.entriesReadCount += readEntriesCount;
        this.entriesReadSize += readEntriesSize;
    }

    @VisibleForTesting
    boolean isDirty() {
        return isDirty;
    }

    void flush() {
        if (!isDirty || activeReset != null) {
            return;
        }

        isDirty = false;
        AckGeneration generation = resetGeneration;
        MarkDeleteEntry entry = lastMarkDeleteEntry;
        if (entry.resetsCursor) {
            isDirty = true;
            return;
        }
        MarkDeleteCallback callback = new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                log.debug("Flushed dirty mark-delete position");
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                if (!state.isClosed()) {
                    isDirty = true;
                }
                log.warn().exception(exception).log("Failed to flush mark-delete position");
            }
        };
        if (isDurable()) {
            asyncMarkDelete(positionAfterRollover(entry.newPosition), entry.properties, callback,
                    new FlushContext(generation, entry.newPosition, entry.propertiesPosition, entry.propertiesOrder));
        } else {
            asyncMarkDelete(entry.newPosition, entry.properties, callback, null);
        }
    }

    @Override
    public int applyMaxSizeCap(int maxEntries, long maxSizeBytes) {
        if (maxSizeBytes == NO_MAX_SIZE_LIMIT) {
            return maxEntries;
        }
        int estimatedEntryCount = estimateEntryCountByBytesSize(maxEntries, maxSizeBytes, readPosition, ledger);
        return Math.min(estimatedEntryCount, maxEntries);
    }

    @Override
    public boolean checkAndUpdateReadPositionChanged() {
        Position lastEntry = ledger.lastConfirmedEntry;
        boolean isReadPositionOnTail = lastEntry == null || readPosition == null
                || (lastEntry.compareTo(readPosition) <= 0);
        boolean isReadPositionChanged = readPosition != null && !readPosition.equals(statsLastReadPosition);
        statsLastReadPosition = readPosition;
        return isReadPositionOnTail || isReadPositionChanged;
    }

    private boolean isCompactionCursor() {
        return COMPACTION_CURSOR_NAME.equals(name);
    }

    @VisibleForTesting
    public State getAndSetState(State state) {
        return STATE_UPDATER.getAndSet(this, state);
    }

    public void setCacheReadEntry(boolean cacheReadEntry) {
        this.cacheReadEntry = cacheReadEntry;
    }

    public boolean isCacheReadEntry() {
        return cacheReadEntry;
    }

    public ManagedLedgerConfig getConfig() {
        return getManagedLedger().getConfig();
    }

    /***
     * Create a non-durable cursor and copy the ack stats.
     */
    @Override
    public ManagedCursor duplicateNonDurableCursor(String nonDurableCursorName) throws ManagedLedgerException {
        NonDurableCursorImpl newNonDurableCursor =
                (NonDurableCursorImpl) ledger.newNonDurableCursor(getMarkDeletedPosition(), nonDurableCursorName);
        lock.readLock().lock();
        try {
            if (individualDeletedMessages != null) {
                this.individualDeletedMessages.forEach(range -> {
                    newNonDurableCursor.individualDeletedMessages.addOpenClosed(
                            range.lowerEndpoint().getLedgerId(),
                            range.lowerEndpoint().getEntryId(),
                            range.upperEndpoint().getLedgerId(),
                            range.upperEndpoint().getEntryId());
                    return true;
                });
            }
        } finally {
            lock.readLock().unlock();
        }
        if (batchDeletedIndexes != null) {
            Objects.requireNonNull(newNonDurableCursor.batchDeletedIndexes);
            for (final var entry : batchDeletedIndexes.tailMap(markDeletePosition, false).entrySet()) {
                newNonDurableCursor.batchDeletedIndexes.put(entry.getKey(), (BitSet) entry.getValue().clone());
            }
        }
        return newNonDurableCursor;
    }

    @Override
    public ManagedCursorAttributes getManagedCursorAttributes() {
        if (managedCursorAttributes != null) {
            return managedCursorAttributes;
        }
        return ATTRIBUTES_UPDATER.updateAndGet(this, old -> old != null ? old : new ManagedCursorAttributes(this));
    }

    @Override
    public ManagedLedgerInternalStats.CursorStats getCursorStats() {
        ManagedLedgerInternalStats.CursorStats cs = new ManagedLedgerInternalStats.CursorStats();
        cs.markDeletePosition = getMarkDeletedPosition().toString();
        cs.readPosition = getReadPosition().toString();
        cs.waitingReadOp = hasPendingReadRequest();
        cs.pendingReadOps = getPendingReadOpsCount();
        cs.messagesConsumedCounter = getMessagesConsumedCounter();
        cs.cursorLedger = getCursorLedger();
        cs.cursorLedgerLastEntry = getCursorLedgerLastEntry();
        cs.individuallyDeletedMessages = getIndividuallyDeletedMessages();
        cs.lastLedgerSwitchTimestamp = DateFormatter.format(getLastLedgerSwitchTimestamp());
        cs.state = getState();
        cs.active = isActive();
        cs.numberOfEntriesSinceFirstNotAckedMessage = getNumberOfEntriesSinceFirstNotAckedMessage();
        cs.totalNonContiguousDeletedMessagesRange = getTotalNonContiguousDeletedMessagesRange();
        cs.properties = getProperties();
        return cs;
    }

    /**
     * Called by ManagedLedgerImpl to execute the Runnable inside the lock to remove the cursor from it's
     * waiting cursors list.
     * The cursor state is set to unregistered, and it can be registered again for waiting in ManagedLedgerImpl.
     */
    void removeWaitingCursorRequested(Runnable removeWaitingCursorRunnable) {
        synchronized (registerToWaitingCursorsLock) {
            if (!registeredToWaitingCursors) {
                // The cursor hasn't been registered, do not attempt to remove
                log.debug("Skipping removing from waiting cursors since it's not registered.");
                return;
            }
            log.debug("Removing from waiting cursors");
            removeWaitingCursorRunnable.run();
            registeredToWaitingCursors = false;
        }
    }

    /**
     * Called by ManagedLedgerImpl to notify that the cursor has been dequeued from the waiting cursors list.
     */
    WaitingRead notifyWaitingCursorDequeued() {
        synchronized (registerToWaitingCursorsLock) {
            registeredToWaitingCursors = false;
            return waitingReadOp;
        }
    }

    /**
     * Called by ManagedLedgerImpl to execute the Runnable inside the lock to remove the cursor from it's
     * waiting cursors list.
     * This method is used to ensure that the cursor is not already registered, resulting in duplicates.
     */
    void addWaitingCursorRequested(Runnable addWaitingCursorRunnable) {
        synchronized (registerToWaitingCursorsLock) {
            if (registeredToWaitingCursors || isClosed()) {
                // The cursor is already registered or closed, do not register again.
                return;
            }
            log.debug("Adding to waiting cursors");
            addWaitingCursorRunnable.run();
            registeredToWaitingCursors = true;
        }
    }

    /**
     * When cache eviction by expected read count is enabled, this method returns the number of cursors
     * that are at the same position or before this cursor, or {@link EntryImpl#NO_EXPECTED_READ_COUNT} for an
     * inactive cursor, so that the entries that it reads aren't cached.
     *
     * @return the number of cursors at the same position or before, or a negative value for no caching
     */
    public int getNumberOfCursorsAtSamePositionOrBefore() {
        if (ledger.isCacheEvictionByExpectedReadCount()) {
            // 0 is the count of an inactive cursor, which doesn't cache the entries it reads
            int numberOfCursors = ledger.getNumberOfCursorsAtSamePositionOrBefore(this);
            return numberOfCursors > 0 ? numberOfCursors : EntryImpl.NO_EXPECTED_READ_COUNT;
        } else if (isCacheReadEntry()) {
            return 1;
        } else {
            return EntryImpl.NO_EXPECTED_READ_COUNT;
        }
    }

    /**
     * Identifies a read ahead of the cursor that {@link #tryStartReadAhead()} started, so that only the read ahead
     * that set it ends it.
     */
    static final class ReadAheadToken {
    }

    // The cursor's read ahead in progress, if any, which only the read ahead that set it clears when it completes
    private final AtomicReference<ReadAheadToken> readAheadInProgress = new AtomicReference<>();

    /** Claims the cursor's read ahead, of which it has at most one in progress; null when one is in progress. */
    ReadAheadToken tryStartReadAhead() {
        ReadAheadToken readAhead = new ReadAheadToken();
        return readAheadInProgress.compareAndSet(null, readAhead) ? readAhead : null;
    }

    @VisibleForTesting
    boolean isReadAheadInProgress() {
        return readAheadInProgress.get() != null;
    }

    /** Ends the read ahead that {@link #tryStartReadAhead()} returned. */
    void readAheadCompleted(ReadAheadToken readAhead) {
        readAheadInProgress.compareAndSet(readAhead, null);
    }
}
