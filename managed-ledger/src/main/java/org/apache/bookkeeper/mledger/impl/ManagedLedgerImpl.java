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
import static com.google.common.base.Preconditions.checkState;
import static java.lang.Math.min;
import static org.apache.bookkeeper.mledger.util.Errors.isNoSuchLedgerExistsException;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.BoundType;
import com.google.common.collect.Lists;
import com.google.common.collect.Queues;
import com.google.common.collect.Range;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import it.unimi.dsi.fastutil.longs.LongLongImmutablePair;
import it.unimi.dsi.fastutil.longs.LongLongPair;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.locks.StampedLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.LongPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.AsyncCallback.CreateCallback;
import org.apache.bookkeeper.client.AsyncCallback.OpenCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BKException.Code;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.BookKeeperClientConfigAccessor;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.Backoff;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.common.util.Retries;
import org.apache.bookkeeper.common.util.ThreadBoundExecutor;
import org.apache.bookkeeper.discover.RegistrationClient;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OffloadCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.TerminateCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.UpdatePropertiesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerAttributes;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.BadVersionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.InvalidCursorPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.LedgerNotExistException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedByAnotherWriterException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerInterceptException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerTerminatedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetadataNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.ManagedLedgerMXBean;
import org.apache.bookkeeper.mledger.OffloadReadHandle;
import org.apache.bookkeeper.mledger.OffloadedLedgerHandle;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.bookkeeper.mledger.PublishTrace.Stage;
import org.apache.bookkeeper.mledger.WaitingEntryCallBack;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl.VoidCallback;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.impl.cache.EntryCache;
import org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheImpl;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor.LastEntryHandle;
import org.apache.bookkeeper.mledger.offload.OffloadUtils;
import org.apache.bookkeeper.mledger.proto.KeyValue;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.NestedPositionInfo;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.mledger.util.CallbackMutex;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.mledger.util.ManagedLedgerImplUtils;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.net.BookieId;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.qos.AsyncTokenBucket;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.policies.data.EnsemblePlacementPolicyConfig;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.apache.pulsar.common.policies.data.OffloadPolicies;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.util.CleanupTask;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.LazyLoadableValue;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.apache.pulsar.metadata.api.Stat;
import org.jspecify.annotations.Nullable;


public class ManagedLedgerImpl implements ManagedLedger, CreateCallback {
    private static final long MegaByte = 1024 * 1024;

    protected static final int AsyncOperationTimeoutSeconds = 30;

    private static final Logger slog = Logger.get(ManagedLedgerImpl.class);

    /**
     * Upper bound of parallel range reads issued for one batched skip-read scan window. Entries beyond
     * the cap are read by the operation's continuation read; the cap bounds the concurrent BK reads, the
     * per-read byte-budget multiplication, and the inflight-reads-limiter permits of a single window.
     */
    @VisibleForTesting
    static final int MAX_BATCHED_READ_RANGES = 4;

    /**
     * The largest distance between the entries around a skipped run inside a batched skip-read window
     * for which the scan reads through the skipped entries instead of splitting the read into two
     * ranges: one request to the bookie reads the merged range, and the entries read in between are
     * released without being delivered, so the skip condition still holds. The same bounds as the
     * replay runs of {@link ManagedCursorImpl#replayRuns}, in entries and by the ledger's average
     * entry size, so that large entries are not read in vain. Only applied when batch reads are
     * enabled: without them, every entry of a range is a bookie read of its own, and reading through a
     * hole would only add wasted reads.
     */
    @VisibleForTesting
    static final int MAX_BATCHED_READ_MERGED_HOLE_DISTANCE = 8;
    @VisibleForTesting
    static final long MAX_BATCHED_READ_MERGED_HOLE_BYTES = 192 * 1024;
    // The most entries and bytes, by the ledger's average entry size, that one merged range spans
    @VisibleForTesting
    static final int MAX_BATCHED_READ_MERGED_RANGE_ENTRIES = 256;
    @VisibleForTesting
    static final long MAX_BATCHED_READ_MERGED_RANGE_BYTES = 1024 * 1024;

    protected final BookKeeper bookKeeper;
    /** Whether the BookKeeper client can batch read: the v2 wire protocol with batch reads enabled. */
    private final boolean batchReadSupported;
    protected final String name;
    protected final Logger log;

    public Logger getLogger() {
        return log;
    }

    private final Map<String, byte[]> ledgerMetadata;
    protected final BookKeeper.DigestType digestType;
    private final AtomicBoolean cacheEvictionScheduled = new AtomicBoolean();

    protected ManagedLedgerConfig config;
    protected volatile Map<String, String> propertiesMap;
    protected final MetaStore store;

    final ConcurrentLongHashMap<CompletableFuture<ReadHandle>> ledgerCache =
            ConcurrentLongHashMap.<CompletableFuture<ReadHandle>>newBuilder()
                    .expectedItems(16) // initial capacity
                    .concurrencyLevel(1) // number of sections
                    .build();
    // Set when closing this managed ledger releases the cached read handles, after which none can be cached
    private volatile boolean readHandlesReleased = false;
    protected final NavigableMap<Long, LedgerInfo> ledgers = new ConcurrentSkipListMap<>();
    protected volatile Stat ledgersStat;
    // The last ledger skipped by managedLedgerForceRecovery, reported once the ledger list without it is stored
    private volatile long skippedLastLedgerId = -1;

    // contains all cursors, where durable cursors are ordered by mark delete position
    private final ManagedCursorContainer cursors = new ManagedCursorContainerImpl();
    // contains active cursors eligible for caching,
    // ordered by read position (when cacheEvictionByMarkDeletedPosition=false) or by mark delete position
    // (when cacheEvictionByMarkDeletedPosition=true)
    private final ActiveManagedCursorContainer activeCursors;
    // The two active cursor containers support different position updates and read-count queries.
    private final boolean cacheEvictionByExpectedReadCount;


    // Ever-increasing counter of entries added
    @VisibleForTesting
    static final AtomicLongFieldUpdater<ManagedLedgerImpl> ENTRIES_ADDED_COUNTER_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ManagedLedgerImpl.class, "entriesAddedCounter");
    @SuppressWarnings("unused")
    private volatile long entriesAddedCounter = 0;
    // Held to update entriesAddedCounter and lastConfirmedEntry as one when an entry is added
    private final StampedLock lastPositionAndCounterLock = new StampedLock();

    static final AtomicLongFieldUpdater<ManagedLedgerImpl> NUMBER_OF_ENTRIES_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ManagedLedgerImpl.class, "numberOfEntries");
    @SuppressWarnings("unused")
    private volatile long numberOfEntries = 0;
    static final AtomicLongFieldUpdater<ManagedLedgerImpl> TOTAL_SIZE_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ManagedLedgerImpl.class, "totalSize");
    @SuppressWarnings("unused")
    private volatile long totalSize = 0;

    // Cursors that are waiting to be notified when new entries are persisted
    final ConcurrentLinkedQueue<ManagedCursorImpl> waitingCursors;

    // Objects that are waiting to be notified when new entries are persisted
    final ConcurrentLinkedQueue<WaitingEntryCallBack> waitingEntryCallBacks;

    // This map is used for concurrent open cursor requests, where the 2nd request will attach a listener to the
    // uninitialized cursor future from the 1st request
    final Map<String, CompletableFuture<ManagedCursor>> uninitializedCursors;

    // The deletes of durable cursors in progress, by cursor name: a concurrent delete of the same cursor completes
    // with the one in progress
    final Map<String, CompletableFuture<Void>> deletingCursors;

    // The factory must not hand the same name to a new ledger while a cursor PUT or DELETE can still commit.
    // Keep this lock independent of the ledger monitor: writes can start with cursor locks held.
    private final Object cursorMetadataLock = new Object();
    private int cursorMetadataOperations;
    private CompletableFuture<Void> cursorMetadataDrained;

    // Cursors whose lazy recovery failed: they are recovered again when opened, and until then they block trimming,
    // since their mark-delete position is unknown
    final Set<String> failedLazyRecoveryCursors;

    // Guarded by this. Retain recovered cursor state for deletion if this fenced instance is still in use.
    private List<ManagedCursorImpl> cursorsRecoveredWhileFenced;

    final EntryCache entryCache;

    private ScheduledFuture<?> timeoutTask;
    private ScheduledFuture<?> checkLedgerRollTask;

    /**
     * This lock is held while the ledgers list or propertiesMap is updated asynchronously on the metadata store.
     * Since we use the store version, we cannot have multiple concurrent updates.
     */
    protected final CallbackMutex metadataMutex = new CallbackMutex();
    protected final CallbackMutex trimmerMutex = new CallbackMutex();
    // Non-null while an async trim metadata update that removed ledgers from memory is in flight.
    // Completes only after ledgers are restored (on failure) and this field is cleared.
    private volatile CompletableFuture<Void> inFlightTrim;

    protected final CallbackMutex offloadMutex = new CallbackMutex();
    private final AutomaticOffloadTriggerController automaticOffloadTriggerController =
            new AutomaticOffloadTriggerController();
    // Identity sentinel for automatic offload requests. The completed Position value is not used.
    public static final CompletableFuture<Position> AUTOMATIC_OFFLOAD_TRIGGER = CompletableFuture
            .completedFuture(PositionFactory.LATEST);

    private enum OffloadRequestSource {
        AUTOMATIC,
        EXPLICIT
    }

    private record OffloadThresholds(long thresholdInBytes, long thresholdInSeconds) {
    }

    @VisibleForTesting
    @Getter
    protected volatile LedgerHandle currentLedger;
    // Guarded by this. Rollover removes an empty current ledger from the list, but cannot delete it from
    // BookKeeper until the replacement is stored. Keep its metadata in case deletion or termination takes over.
    private LedgerInfo pendingEmptyLedger;
    protected volatile long currentLedgerEntries = 0;
    protected volatile long currentLedgerSize = 0;
    protected volatile long lastLedgerCreatedTimestamp = 0;
    private volatile long lastLedgerCreationFailureTimestamp = 0;
    private long lastLedgerCreationInitiationTimestamp = 0;
    // Identifies the ledger creation in progress, so that the late completion of a creation that was given up on is
    // discarded instead of replacing the current ledger
    private long ledgerCreationGeneration = 0;
    // The result of the close, set before the state becomes Closed
    private Futures.CloseFuture closeResult;
    // Completes when the adds that filled their ledger got their callback. Such an add leaves pendingAddEntries and
    // gets its callback when BookKeeper has closed the ledger, so the close of the managed ledger waits for this future
    private volatile CompletableFuture<Void> addsClosingTheirLedger = CompletableFuture.completedFuture(null);

    // Replaced under the ledger lock and read by cursors without that lock. State.Terminated rejects writes
    // immediately, but the final position is only safe to report to readers after this future succeeds.
    private volatile CompletableFuture<Position> terminationFuture;
    // Guarded by this. Set when closing the current ledger to terminate failed: a BookKeeper write handle replays the
    // failure of its first close, so a retry recovers the ledger instead of closing that handle again.
    private boolean terminationLedgerCloseFailed;
    // Guarded by this. A successful BookKeeper close or recovery lets a retry skip straight to the metadata write.
    private boolean terminationPositionReady;
    // A terminated ledger never rolls over. Only a read handle retained on reopen or recovery is safe to close
    // after fencing, since closing a write handle can change the ledger metadata.
    private volatile boolean hasTerminationReadHandle;
    // Ordinary metadata writes carry the position only after the dedicated termination write succeeds.
    private volatile Position persistedTerminationPosition;
    // Guarded by this.
    private Migration migration;

    private long lastOffloadLedgerId = 0;
    private volatile long lastOffloadSuccessTimestamp = 0;
    private volatile long lastOffloadFailureTimestamp = 0;

    protected volatile ManagedLedgerException interceptorException = null;

    private int minBacklogCursorsForCaching = 0;
    private int minBacklogEntriesForCaching = 1000;
    private int maxBacklogBetweenCursorsForCaching = 1000;

    private static final Random random = new Random(System.currentTimeMillis());
    private long maximumRolloverTimeMs;
    protected final Supplier<CompletableFuture<Boolean>> mlOwnershipChecker;

    volatile Position lastConfirmedEntry;

    @Getter
    private volatile Position lastTrimmedPosition;

    protected ManagedLedgerInterceptor managedLedgerInterceptor;

    protected volatile long lastAddEntryTimeMs = 0;
    private long inactiveLedgerRollOverTimeMs = 0;

    /** A signal that may trigger all the subsequent OpAddEntry of current ledger to be failed due to timeout. **/
    protected volatile AtomicBoolean currentLedgerTimeoutTriggered;

    protected static final int DEFAULT_LEDGER_DELETE_RETRIES = 3;
    protected static final int DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC = 60;
    private static final String MIGRATION_STATE_PROPERTY = "migrated";
    // If "currentLedger" was closed by the component "auto-replication", Managed ledger will determine the LAC from
    // ledger metadata stored. This variable used to record the result of the latest once re-checking.
    private Pair<Long, CompletableFuture<Integer>> ledgerRecheckInProgress = new ImmutablePair<>(-1L,
            CompletableFuture.completedFuture(Code.OK));
    // The ledger of the recheck in progress and the error that started it, guarded by this: a recheck of a fenced
    // ledger that started while the metadata session was alive waits for the metadata service, so the managed ledger
    // is fenced at once if the session is lost meanwhile
    private LedgerHandle ledgerRecheckHandle;
    private int ledgerRecheckErrorCode;

    public enum State {
        None, // Uninitialized
        LedgerOpened, // A ledger is ready to write into
        ClosingLedger, // Closing current ledger
        ClosedLedger, // Current ledger has been closed and there's no pending
                      // operation
        CreatingLedger, // Creating a new ledger
        Closed, // ManagedLedger has been closed
        Fenced {
            @Override
            public boolean isFenced() {
                return true;
            }
        }, // A managed ledger is fenced when there is some concurrent
                // access from a different session/machine. In this state the
                // managed ledger will throw exception for all operations, since
                // the new instance will take over
        FencedForDeletion {
            @Override
            public boolean isFenced() {
                return true;
            }
        }, // A managed ledger is fenced for deletion
        // which allows truncate/delete operation to proceed but the rest
        // of teh rules from the Fenced state apply.
        Terminated, // Managed ledger was terminated and no more entries
                    // are allowed to be added. Reads are allowed
        WriteFailed; // The state that is transitioned to when a BK write failure happens
                    // After handling the BK write failure, managed ledger will get signalled to create a new ledger

        public boolean isFenced() {
            return false;
        }
    }



    protected static final AtomicReferenceFieldUpdater<ManagedLedgerImpl, State> STATE_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(ManagedLedgerImpl.class, State.class, "state");
    protected volatile State state = null;
    private volatile boolean migrated = false;
    // Set when the factory abandons the initialization, so that it stops before its next step
    private volatile boolean initializationAbandoned = false;

    @Getter
    private final OrderedScheduler scheduledExecutor;
    // The cursors' checks for new entries after newEntriesCheckDelayInMillis, one scheduled task for those due together
    private final CoalescingDelayedTasks newEntriesChecks;

    @Getter
    protected final ThreadBoundExecutor executor;

    // Captured at ledger creation so configuration updates cannot change affinity with callbacks still queued.
    private final boolean readEntriesCallbackInline;

    @Getter
    private final ManagedLedgerFactoryImpl factory;

    @Getter
    protected final ManagedLedgerMBeanImpl mbean;
    protected final Clock clock;

    protected static final AtomicLongFieldUpdater<ManagedLedgerImpl> ADD_OP_COUNT_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ManagedLedgerImpl.class, "addOpCount");
    private volatile long addOpCount = 0;

    /**
     * Queue of pending entries to be added to the managed ledger. Typically, entries are queued when a new ledger is.
     * created asynchronously and hence there is no ready ledger to write into.
     */
    final ConcurrentLinkedQueue<OpAddEntry> pendingAddEntries = new ConcurrentLinkedQueue<>();

    @Getter
    private final ManagedLedgerAttributes managedLedgerAttributes;

    /**
     * This variable is used for testing the tests.
     * ManagedLedgerTest#testManagedLedgerWithPlacementPolicyInCustomMetadata()
     */
    @VisibleForTesting
    Map<String, byte[]> createdLedgerCustomMetadata;

    private long lastEvictOffloadedLedgers;
    private static final int MINIMUM_EVICTION_INTERVAL_DIVIDER = 10;

    // Semaphore to limit concurrent ledger deletion
    private Semaphore deleteLedgerSemaphore = null;
    // Executor service for executing ledger deletion tasks
    private ExecutorService deleteLedgerExecutor = null;

    // Adds are handed over to the executor in batches. Publishing threads append to the add entry handover queue; the
    // thread that finds no handover batch scheduled submits one, and that task runs the adds queued by then. The
    // executor's own queue then sees one task per batch rather than one per add, so concurrent publishers contend on
    // it once per batch, and other executor work (add completions, cursor notifications) does not wait behind a task
    // per published message. A handover batch runs at most addEntryHandoverMaxBatchItems adds, and stops before taking
    // an entry that would exceed addEntryHandoverMaxBatchBytesSize bytes (an oversized entry runs alone), so a ledger
    // with large entries does not hold the executor thread from the ledgers that share it for long. Both are captured
    // when the ledger is opened; a max batch items of 0 or 1 disables batching, and each add is then handed over to
    // the executor as a task of its own.
    private final Executor addEntryBatchingExecutor;
    // Chunk size of the add entry handover queue; the queue grows by linking chunks of this size when a batch backs up.
    private static final int ADD_ENTRY_HANDOVER_QUEUE_CHUNK_SIZE = 512;

    public ManagedLedgerImpl(ManagedLedgerFactoryImpl factory, BookKeeper bookKeeper, MetaStore store,
            ManagedLedgerConfig config, OrderedScheduler scheduledExecutor,
            final String name) {
        this(factory, bookKeeper, store, config, scheduledExecutor, name, null);
    }

    public ManagedLedgerImpl(ManagedLedgerFactoryImpl factory, BookKeeper bookKeeper, MetaStore store,
            ManagedLedgerConfig config, OrderedScheduler scheduledExecutor,
            final String name, final Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
        cacheEvictionByExpectedReadCount = config.isCacheEvictionByExpectedReadCount();
        if (cacheEvictionByExpectedReadCount) {
            activeCursors = new ActiveManagedCursorContainerImpl(
                    config.getContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis());
        } else {
            activeCursors = new ManagedCursorContainerImpl();
        }
        this.factory = factory;
        this.bookKeeper = bookKeeper;
        this.batchReadSupported = BookKeeperClientConfigAccessor.supportsBatchRead(bookKeeper);
        this.config = config;
        this.store = store;
        this.name = name;
        this.log = slog.with().ctx(config.getLoggerContext()).attr("managedLedger", name).build();
        this.ledgerMetadata = LedgerMetadataUtils.buildBaseManagedLedgerMetadata(name);
        this.digestType = BookKeeper.DigestType.fromApiDigestType(config.getDigestType());
        this.scheduledExecutor = scheduledExecutor;
        // Benchmarks and tests that don't schedule anything create a ledger without a scheduler
        this.newEntriesChecks = scheduledExecutor != null
                ? new CoalescingDelayedTasks(scheduledExecutor.chooseThread(name)) : null;
        // The main worker pool is an OrderedExecutor whose threads implement ThreadBoundExecutor (the BookKeeper client
        // relies on the same cast for its ledger handles). The ledger callbacks are pinned to this thread through
        // withOrderingKey, so their processing can run inline with executeOrRun() instead of re-queueing.
        this.executor = (ThreadBoundExecutor) bookKeeper.getMainWorkerPool().chooseThread(name);
        this.readEntriesCallbackInline = config.isReadEntriesCallbackInline();
        this.addEntryBatchingExecutor = config.getAddEntryHandoverMaxBatchItems() > 1
                ? new BatchingExecutorWrapper(executor, ADD_ENTRY_HANDOVER_QUEUE_CHUNK_SIZE,
                        config.getAddEntryHandoverMaxBatchItems(),
                        config.getAddEntryHandoverMaxBatchBytesSize() > 0
                                ? config.getAddEntryHandoverMaxBatchBytesSize() : Long.MAX_VALUE,
                        t -> log.error().exception(t).log("Failed to process an add entry request"),
                        (add, rejection) -> ((AddEntryHandover) add).rejected(rejection))
                : this.executor;
        TOTAL_SIZE_UPDATER.set(this, 0);
        NUMBER_OF_ENTRIES_UPDATER.set(this, 0);
        ENTRIES_ADDED_COUNTER_UPDATER.set(this, 0);
        STATE_UPDATER.set(this, State.None);
        this.ledgersStat = null;
        this.mbean = new ManagedLedgerMBeanImpl(this);
        if (config.getManagedLedgerInterceptor() != null) {
            this.managedLedgerInterceptor = config.getManagedLedgerInterceptor();
        }
        this.entryCache = factory.getEntryCacheManager().getEntryCache(this);
        this.waitingCursors = Queues.newConcurrentLinkedQueue();
        this.waitingEntryCallBacks = Queues.newConcurrentLinkedQueue();
        this.uninitializedCursors = new HashMap<>();
        this.deletingCursors = new HashMap<>();
        this.failedLazyRecoveryCursors = new HashSet<>();
        this.clock = config.getClock();

        // Get the next rollover time. Add a random value upto 5% to avoid rollover multiple ledgers at the same time
        this.maximumRolloverTimeMs = getMaximumRolloverTimeMs(config);
        this.mlOwnershipChecker = mlOwnershipChecker;
        this.propertiesMap = new ConcurrentHashMap<>();
        this.inactiveLedgerRollOverTimeMs = config.getInactiveLedgerRollOverTimeMs();
        this.minBacklogCursorsForCaching = config.getMinimumBacklogCursorsForCaching();
        this.minBacklogEntriesForCaching = config.getMinimumBacklogEntriesForCaching();
        this.maxBacklogBetweenCursorsForCaching = config.getMaxBacklogBetweenCursorsForCaching();
        this.managedLedgerAttributes = new ManagedLedgerAttributes(this);
        if (config.getLedgerDeletionSemaphore() != null) {
            this.deleteLedgerSemaphore = config.getLedgerDeletionSemaphore();
            this.deleteLedgerExecutor = config.getLedgerDeleteExecutor();
        }
    }

    /**
     * Abandons the initialization of this instance, because it timed out or the factory is shut down. The
     * initialization fails before its next step, instead of fencing the ledgers or updating the metadata of an
     * instance that a retried open initializes.
     */
    void abandonInitialization() {
        initializationAbandoned = true;
    }

    /**
     * Fails the initialization if it has been abandoned.
     *
     * @return true if the initialization was abandoned and failed
     */
    protected boolean failInitializationIfAbandoned(ManagedLedgerInitializeLedgerCallback callback) {
        if (!initializationAbandoned) {
            return false;
        }
        callback.initializeFailed(new ManagedLedgerException("Managed ledger initialization was abandoned"));
        return true;
    }

    synchronized void initialize(final ManagedLedgerInitializeLedgerCallback callback, final Object ctx) {
        log.info().attr("lazyCursorRecovery", config.isLazyCursorRecovery())
                .attr("triggerOffloadOnTopicLoad", config.isTriggerOffloadOnTopicLoad())
                .log("Opening managed ledger");

        // Fetch the list of existing ledgers in the managed ledger
        store.getManagedLedgerInfo(name, config.isCreateIfMissing(), config.getProperties(),
                new MetaStoreCallback<ManagedLedgerInfo>() {
            @Override
            public void operationComplete(ManagedLedgerInfo mlInfo, Stat stat) {
                if (failInitializationIfAbandoned(callback)) {
                    return;
                }
                ledgersStat = stat;
                if (mlInfo.hasTerminatedPosition()) {
                    NestedPositionInfo terminatedPosition = mlInfo.getTerminatedPosition();
                    lastConfirmedEntry =
                            PositionFactory.create(terminatedPosition.getLedgerId(), terminatedPosition.getEntryId());
                    persistedTerminationPosition = lastConfirmedEntry;
                    state = State.Terminated;
                    log.info().attr("lastConfirmedEntry", lastConfirmedEntry)
                            .log("Recovering managed ledger terminated");
                }
                for (int i = 0; i < mlInfo.getLedgerInfosCount(); i++) {
                    LedgerInfo ls = mlInfo.getLedgerInfoAt(i);
                    // A shadow managed ledger has already loaded the ledgers of its source. Keep those, because its own
                    // stored copy can still have the entry count from before the source closed the ledger.
                    ledgers.putIfAbsent(ls.getLedgerId(), ls);
                }

                Map<String, String> loadedProperties = new ConcurrentHashMap<>();
                for (int i = 0; i < mlInfo.getPropertiesCount(); i++) {
                    KeyValue property = mlInfo.getPropertyAt(i);
                    loadedProperties.put(property.getKey(), property.getValue());
                }
                migrated = mlInfo.hasTerminatedPosition()
                        && loadedProperties.containsKey(MIGRATION_STATE_PROPERTY);
                if (managedLedgerInterceptor != null) {
                    managedLedgerInterceptor.onManagedLedgerPropertiesInitialize(loadedProperties);
                }
                propertiesMap = loadedProperties;

                // Last ledger stat may be zeroed, we must update it
                if (!ledgers.isEmpty() && isLastLedgerDeletedFromBookKeeper()) {
                    // An empty successor may have been dropped during rollover, leaving a closed, offloaded
                    // ledger last even on a writable managed ledger. Its stored entry count and size are final.
                    if (state == State.Terminated || managedLedgerInterceptor == null) {
                        initializeBookKeeper(callback);
                    } else {
                        long id = ledgers.lastKey();
                        LastEntryHandle lastEntry =
                                () -> getLedgerHandle(id).thenCompose(ManagedLedgerImpl::readLastEntry);
                        initializeAfterInterceptor(callback, FutureUtil.supplySafely(
                                () -> managedLedgerInterceptor.onManagedLedgerLastLedgerInitialize(name, lastEntry)));
                    }
                } else if (!ledgers.isEmpty()) {
                    final long id = ledgers.lastKey();
                    OpenCallback opencb = (rc, lh, ctx1) -> {
                        executor.execute(() -> {
                            mbean.endDataLedgerOpenOp();
                            log.debug().attr("ledgerId", id)
                                    .attr("rc", BKException.getMessage(rc))
                                    .log("Opened ledger");
                            if (rc == BKException.Code.OK) {
                                LedgerInfo recoveredInfo = ledgers.compute(id, (ledgerId, oldInfo) -> {
                                    LedgerInfo info = new LedgerInfo();
                                    if (oldInfo != null) {
                                        info.copyFrom(oldInfo);
                                    } else {
                                        info.setLedgerId(ledgerId);
                                    }
                                    long entries = lh.getLastAddConfirmed() + 1;
                                    // A terminated managed ledger keeps its empty last ledger. Leave its timestamp
                                    // at 0, as before the reopen: with a close timestamp, a search by timestamp could
                                    // start after all the entries, and the time-based offload would pick the ledger.
                                    return info.setEntries(entries).setSize(lh.getLength())
                                            .setTimestamp(entries > 0 ? clock.millis() : 0);
                                });
                                // If recovery previously dropped an empty terminal ledger, its predecessor
                                // is a historical ledger and must keep using its own entry count.
                                boolean retainHandle = state == State.Terminated
                                        && id == lastConfirmedEntry.getLedgerId();
                                if (retainHandle) {
                                    currentLedgerEntries = recoveredInfo.getEntries();
                                    currentLedgerSize = recoveredInfo.getSize();
                                    currentLedger = lh;
                                    hasTerminationReadHandle = true;
                                }
                                if (managedLedgerInterceptor != null) {
                                    CompletableFuture<Void> interceptorResult = FutureUtil.supplySafely(
                                            () -> managedLedgerInterceptor.onManagedLedgerLastLedgerInitialize(
                                                    name, createLastEntryHandle(lh)));
                                    if (!retainHandle) {
                                        interceptorResult = interceptorResult.whenComplete(
                                                (ignored, error) -> closeReadHandleAsync(lh, log));
                                    }
                                    initializeAfterInterceptor(callback, interceptorResult);
                                } else {
                                    if (!retainHandle) {
                                        closeReadHandleAsync(lh, log);
                                    }
                                    initializeBookKeeper(callback);
                                }
                            } else if (isNoSuchLedgerExistsException(rc)) {
                                log.warn().attr("ledgerId", id).log("Ledger not found");
                                ledgers.remove(id);
                                initializeBookKeeper(callback);
                            } else if (shouldSkipUnrecoverableLastLedger(rc)) {
                                log.warn().attr("ledgerId", id)
                                        .attr("rc", BKException.getMessage(rc))
                                        .log("Failed to recover the last ledger, skipping it because"
                                                + " managedLedgerForceRecovery is enabled");
                                ledgers.remove(id);
                                skippedLastLedgerId = id;
                                initializeBookKeeper(callback);
                            } else {
                                log.error().attr("ledgerId", id)
                                        .attr("rc", BKException.getMessage(rc))
                                        .log("Failed to open ledger");
                                callback.initializeFailed(createManagedLedgerException(rc));
                                return;
                            }
                        });
                    };

                    log.debug().attr("ledgerId", id).log("Opening ledger");
                    mbean.startDataLedgerOpenOp();
                    bookKeeper.newOpenLedgerOp()
                            .withRecovery(true)
                            .withLedgerId(id)
                            .withDigestType(config.getDigestType())
                            .withPassword(config.getPassword())
                            .withKeepUpdateMetadata(true)
                            .withLoggerContext(log)
                            .withOrderingKey(name)
                            .execute()
                            .whenComplete((rh, ex) -> completeOpenCallback(log, id, opencb, rh, ex));
                } else {
                    initializeBookKeeper(callback);
                }
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                handleBadVersion(e);
                if (e instanceof MetadataNotFoundException) {
                    callback.initializeFailed(new ManagedLedgerNotFoundException(e));
                } else {
                    callback.initializeFailed(new ManagedLedgerException(e));
                }
            }
        });

        scheduleAddEntryTimeoutTask();
    }

    private void initializeAfterInterceptor(ManagedLedgerInitializeLedgerCallback callback,
                                            CompletableFuture<Void> interceptorResult) {
        interceptorResult
                .thenRun(() -> initializeBookKeeper(callback))
                .exceptionally(ex -> {
                    callback.initializeFailed(
                            new ManagedLedgerInterceptException(FutureUtil.unwrapCompletionException(ex)));
                    return null;
                });
    }

    protected LastEntryHandle createLastEntryHandle(LedgerHandle lh) {
        return () -> readLastEntry(lh);
    }

    private static CompletableFuture<Optional<Entry>> readLastEntry(ReadHandle handle) {
        long entryId = handle.getLastAddConfirmed();
        if (entryId < 0) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return handle.readAsync(entryId, entryId).thenApply(entries -> {
            try (entries) {
                LedgerEntry entry = entries != null ? entries.getEntry(entryId) : null;
                return Optional.ofNullable(entry).map(e -> EntryImpl.create(e, EntryImpl.NO_EXPECTED_READ_COUNT));
            }
        });
    }

    /**
     * Whether the last ledger, which failed to open with {@code rc}, may be dropped instead of failing the open, as
     * PIP-327 allows. Opening with recovery reports any recovery failure as {@code LedgerRecoveryException}, including
     * one caused by bookies that are only temporarily unavailable; timeouts, authorization failures and errors raised
     * before recovery starts still fail the open. A managed ledger that doesn't own its ledgers never drops one here.
     */
    private boolean shouldSkipUnrecoverableLastLedger(int rc) {
        return config.isLedgerForceRecovery() && ownsLedgerData() && rc == BKException.Code.LedgerRecoveryException;
    }

    private void reportSkippedLastLedger() {
        long ledgerId = skippedLastLedgerId;
        if (ledgerId == -1) {
            return;
        }
        skippedLastLedgerId = -1;
        log.error().attr("ledgerId", ledgerId)
                .log("Skipped the last ledger, which can't be recovered, because managedLedgerForceRecovery is"
                        + " enabled. Its entries are lost, and the ledger is left in BookKeeper");
        if (config.getNonRecoverableDataMetricsCallback() != null) {
            config.getNonRecoverableDataMetricsCallback().onSkipNonRecoverableLedger(ledgerId);
        }
    }

    private boolean isLastLedgerDeletedFromBookKeeper() {
        LedgerInfo lastLedger = ledgers.lastEntry().getValue();
        return lastLedger.hasOffloadContext()
                && lastLedger.getOffloadContext().isComplete()
                && lastLedger.getOffloadContext().isBookkeeperDeleted();
    }

    protected synchronized void initializeBookKeeper(final ManagedLedgerInitializeLedgerCallback callback) {
        if (failInitializationIfAbandoned(callback)) {
            return;
        }
        log.debug().attr("ledgers", ledgers).log("Initializing bookkeeper");

        // Calculate total entries and size
        final List<Long> emptyLedgersToBeDeleted = Collections.synchronizedList(new ArrayList<>());
        Iterator<LedgerInfo> iterator = ledgers.values().iterator();
        while (iterator.hasNext()) {
            LedgerInfo li = iterator.next();
            if (li.getEntries() > 0) {
                NUMBER_OF_ENTRIES_UPDATER.addAndGet(this, li.getEntries());
                TOTAL_SIZE_UPDATER.addAndGet(this, li.getSize());
            } else if (state != State.Terminated) {
                // A terminated managed ledger keeps its empty ledgers in the list, as it did before it was reopened,
                // because deleting the managed ledger only deletes the ledgers in this list.
                iterator.remove();
                emptyLedgersToBeDeleted.add(li.getLedgerId());
            }
        }

        if (state == State.Terminated) {
            // When recovering a terminated managed ledger, we don't need to create
            // a new ledger for writing, since no more writes are allowed.
            // We just move on to the next stage
            initializeCursors(callback);
            return;
        }

        final MetaStoreCallback<Void> storeLedgersCb = new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void v, Stat stat) {
                ledgersStat = stat;
                reportSkippedLastLedger();
                emptyLedgersToBeDeleted.forEach(ledgerId -> {
                    long timestampOfDeletingEmptyLedgers = System.currentTimeMillis();
                    asyncDeleteLedgerWithConcurrencyLimit(ledgerId, (rc, ctx) -> {
                        log.info().attr("ledgerId", ledgerId)
                            .attr("cost ms", System.currentTimeMillis() - timestampOfDeletingEmptyLedgers)
                            .attr("rc", rc).log("Deleted empty ledger");
                    }, null);
                });
                initializeCursors(callback);
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                handleBadVersion(e);
                if (e instanceof BadVersionException) {
                    // BadVersion proves this ledger was never published. Fenced close skips write handles,
                    // so close this handle before deleting the orphan. Other failures can have committed the write.
                    LedgerHandle unpublishedLedger = currentLedger;
                    unpublishedLedger.closeAsync().whenComplete((__, error) -> {
                        if (error != null) {
                            log.debug().exception(error)
                                    .log("Failed to close an unpublished ledger after initialization");
                        }
                        mbean.startDataLedgerDeleteOp();
                        asyncDeleteLedgerWithConcurrencyLimit(unpublishedLedger.getId(), (rc, ctx) -> {
                            mbean.endDataLedgerDeleteOp();
                            if (rc != BKException.Code.OK) {
                                log.debug().attr("ledgerId", unpublishedLedger.getId())
                                        .attr("rc", BKException.getMessage(rc))
                                        .log("Failed to delete an unpublished ledger after initialization");
                            }
                        }, null);
                    });
                }
                callback.initializeFailed(new ManagedLedgerException(e));
            }
        };

        // Create a new ledger to start writing
        this.lastLedgerCreationInitiationTimestamp = System.currentTimeMillis();
        mbean.startDataLedgerCreateOp();

        long startTimeOfCreateLedger = System.currentTimeMillis();
        asyncCreateLedger(bookKeeper, config, digestType, (rc, lh, ctx) -> {

            if (checkAndCompleteLedgerOpTask(rc, lh, ctx)) {
                return;
            }

            executor.execute(() -> {
                mbean.endDataLedgerCreateOp();
                if (rc != BKException.Code.OK) {
                    log.error().attr("rc", rc).attr("message", BKException.getMessage(rc)).log("Error creating ledger");
                    callback.initializeFailed(createManagedLedgerException(rc));
                    return;
                }

                log.info().attr("ledgerId", lh.getId())
                        .attr("previousLedgerId", currentLedger == null ? "null" : currentLedger.getId())
                        .attr("cost ms", System.currentTimeMillis() - startTimeOfCreateLedger)
                        .log("Created ledger after closed");
                STATE_UPDATER.set(this, State.LedgerOpened);
                updateLastLedgerCreatedTimeAndScheduleRolloverTask();
                currentLedger = lh;
                currentLedgerTimeoutTriggered = new AtomicBoolean();

                lastConfirmedEntry = PositionFactory.create(lh.getId(), -1);
                // bypass empty ledgers, find last ledger with Message if possible.
                while (lastConfirmedEntry.getEntryId() == -1) {
                    Map.Entry<Long, LedgerInfo> formerLedger = ledgers.lowerEntry(lastConfirmedEntry.getLedgerId());
                    if (formerLedger != null) {
                        LedgerInfo ledgerInfo = formerLedger.getValue();
                        lastConfirmedEntry =
                                PositionFactory.create(ledgerInfo.getLedgerId(), ledgerInfo.getEntries() - 1);
                    } else {
                        break;
                    }
                }

                LedgerInfo info = new LedgerInfo().setLedgerId(lh.getId()).setTimestamp(0);
                ledgers.put(lh.getId(), info);

                // Save it back to ensure all nodes exist
                store.asyncUpdateLedgerIds(name, getManagedLedgerInfo(), ledgersStat, storeLedgersCb);
            });
        }, ledgerMetadata, log);
    }

    protected void initializeCursors(final ManagedLedgerInitializeLedgerCallback callback) {
        if (failInitializationIfAbandoned(callback)) {
            return;
        }
        log.debug("Initializing cursors");
        store.getCursors(name, new MetaStoreCallback<List<String>>() {
            @Override
            public void operationComplete(List<String> consumers, Stat s) {
                // Load existing cursors
                final AtomicInteger cursorCount = new AtomicInteger(consumers.size());
                log.debug().attr("count", consumers.size()).log("Found cursors");

                if (consumers.isEmpty()) {
                    callback.initializeComplete();
                    return;
                }

                if (!ManagedLedgerImpl.this.config.isLazyCursorRecovery()) {
                    log.debug("Loading cursors");

                    for (final String cursorName : consumers) {
                        final long timestampStartRecoverCursor = System.currentTimeMillis();
                        log.info().attr("cursorName", cursorName).log("Loading cursor");
                        final ManagedCursorImpl cursor;
                        cursor = createCursor(ManagedLedgerImpl.this.bookKeeper, cursorName);

                        cursor.recover(new VoidCallback() {
                            @Override
                            public void operationComplete() {
                                log.info().attr("cursorName", cursorName)
                                        .attr("position", cursor.getMarkDeletedPosition())
                                        .attr("remaining", cursorCount.get() - 1)
                                        .attr("cost ms",  System.currentTimeMillis() - timestampStartRecoverCursor)
                                        .log("Recovery for cursor completed");
                                ManagedLedgerException registrationFailure = tryRegisterRecoveredCursor(cursor);
                                if (registrationFailure != null) {
                                    cursor.closeReadOnlyCursorLedger();
                                    if (cursorCount.getAndSet(-1) > 0) {
                                        callback.initializeFailed(registrationFailure);
                                    }
                                    return;
                                }

                                if (cursorCount.decrementAndGet() == 0) {
                                    // The initialization is now completed, register the jmx mbean
                                    callback.initializeComplete();
                                }
                            }

                            @Override
                            public void operationFailed(ManagedLedgerException exception) {
                                log.warn().attr("cursorName", cursorName).exception(exception)
                                        .attr("cost ms",  System.currentTimeMillis() - timestampStartRecoverCursor)
                                        .log("Recovery for cursor failed");
                                cursorCount.set(-1);
                                callback.initializeFailed(exception);
                            }
                        });
                    }
                } else {
                    // Lazily recover cursors by put them to uninitializedCursors map.
                    for (final String cursorName : consumers) {
                        recoverCursorLazily(cursorName);
                    }
                    // Complete ledger recovery.
                    callback.initializeComplete();
                }
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                log.warn().exception(e).log("Failed to get the cursors list");
                callback.initializeFailed(new ManagedLedgerException(e));
            }
        });
    }

    private synchronized CompletableFuture<ManagedCursor> recoverCursorLazily(String cursorName) {
        log.debug().attr("cursorName", cursorName).log("Recovering cursor lazily");
        final ManagedCursorImpl cursor = createCursor(bookKeeper, cursorName);
        final long timestampStartRecoverCursor = System.currentTimeMillis();
        CompletableFuture<ManagedCursor> cursorRecoveryFuture = new CompletableFuture<>();
        uninitializedCursors.put(cursorName, cursorRecoveryFuture);

        cursor.recover(new VoidCallback() {
            @Override
            public void operationComplete() {
                log.info().attr("cursorName", cursorName)
                        .attr("position", cursor.getMarkDeletedPosition())
                        .attr("cost ms",  System.currentTimeMillis() - timestampStartRecoverCursor)
                        .log("Lazy recovery for cursor completed");
                final ManagedLedgerException registrationFailure;
                synchronized (ManagedLedgerImpl.this) {
                    failedLazyRecoveryCursors.remove(cursorName);
                    registrationFailure = tryRegisterRecoveredCursor(cursor);
                    if (registrationFailure == null) {
                        uninitializedCursors.remove(cursorName).complete(cursor);
                        return;
                    }
                    uninitializedCursors.remove(cursorName);
                }
                // Release the local recovery handle without changing the persisted cursor.
                cursor.closeReadOnlyCursorLedger();
                cursorRecoveryFuture.completeExceptionally(registrationFailure);
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                log.warn().attr("cursorName", cursorName).exception(exception)
                        .attr("cost ms",  System.currentTimeMillis() - timestampStartRecoverCursor)
                        .log("Lazy recovery for cursor failed");
                synchronized (ManagedLedgerImpl.this) {
                    failedLazyRecoveryCursors.add(cursorName);
                    uninitializedCursors.remove(cursorName).completeExceptionally(exception);
                }
            }
        });
        return cursorRecoveryFuture;
    }

    private synchronized @Nullable ManagedLedgerException tryRegisterRecoveredCursor(ManagedCursorImpl cursor) {
        State currentState = state;
        if (currentState == State.FencedForDeletion) {
            // Make the cursor visible to deletion before dropping its pending recovery record.
            addCursor(cursor);
            return new ManagedLedgerFencedException();
        }
        if (currentState == State.Fenced) {
            if (cursorsRecoveredWhileFenced == null) {
                cursorsRecoveredWhileFenced = new ArrayList<>();
            }
            cursorsRecoveredWhileFenced.add(cursor);
            return new ManagedLedgerFencedException();
        }
        if (currentState == State.Closed) {
            return new ManagedLedgerAlreadyClosedException("Managed ledger is closed");
        }
        cursor.setActive();
        addCursor(cursor);
        return null;
    }

    private void addCursor(ManagedCursorImpl cursor) {
        Position positionForOrdering = null;
        if (cursor.isDurable()) {
            positionForOrdering = cursor.getMarkDeletedPosition();
            if (positionForOrdering == null) {
                positionForOrdering = PositionFactory.EARLIEST;
            }
        }
        cursors.add(cursor, positionForOrdering);
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public Position addEntry(byte[] data) throws InterruptedException, ManagedLedgerException {
        return addEntry(data, 0, data.length);
    }

    @Override
    public Position addEntry(byte[] data, int numberOfMessages) throws InterruptedException, ManagedLedgerException {
        return addEntry(data, numberOfMessages, 0, data.length);
    }

    @Override
    public Position addEntry(byte[] data, int offset, int length) throws InterruptedException, ManagedLedgerException {
        return addEntry(data, 1, offset, length);
    }

    @Override
    public Position addEntry(byte[] data, int numberOfMessages, int offset, int length) throws InterruptedException,
            ManagedLedgerException {
        final CountDownLatch counter = new CountDownLatch(1);
        // Result list will contain the status exception and the resulting
        // position
        class Result {
            ManagedLedgerException status = null;
            Position position = null;
        }
        final Result result = new Result();

        asyncAddEntry(data, numberOfMessages, offset, length, new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                result.position = position;
                counter.countDown();
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                result.status = exception;
                counter.countDown();
            }
        }, null);

        counter.await();

        if (result.status != null) {
            log.error().exception(result.status).log("Error adding entry");
            throw result.status;
        }

        return result.position;
    }

    @Override
    public void asyncAddEntry(final byte[] data, final AddEntryCallback callback, final Object ctx) {
        asyncAddEntry(data, 0, data.length, callback, ctx);
    }

    @Override
    public void asyncAddEntry(final byte[] data, int offset, int length, final AddEntryCallback callback,
            final Object ctx) {
        ByteBuf buffer = Unpooled.wrappedBuffer(data, offset, length);
        asyncAddEntry(buffer, callback, ctx);
    }

    @Override
    public void asyncAddEntry(final byte[] data, int numberOfMessages, int offset, int length,
                              final AddEntryCallback callback, final Object ctx) {
        ByteBuf buffer = Unpooled.wrappedBuffer(data, offset, length);
        asyncAddEntry(buffer, numberOfMessages, callback, ctx);
    }

    @Override
    public void asyncAddEntry(ByteBuf buffer, AddEntryCallback callback, Object ctx) {
        asyncAddEntry(buffer, 1, callback, ctx);
    }

    @Override
    public void asyncAddEntry(ByteBuf buffer, int numberOfMessages, AddEntryCallback callback, Object ctx) {
        log.debug().attr("size", buffer.readableBytes()).attr("state", state).log("asyncAddEntry");

        // retain buffer in this thread
        buffer.retain();

        // Jump to specific thread to avoid contention from writers writing from different threads, handing the adds
        // over in batches unless batching is disabled.
        try {
            var handover = new AddEntryHandover(buffer, numberOfMessages, callback, ctx);
            if (handover.trace != null && !(addEntryBatchingExecutor instanceof BatchingExecutorWrapper)) {
                handover.beforeOffer();
            }
            addEntryBatchingExecutor.execute(handover);
        } catch (RuntimeException e) {
            // The add will not run: release the buffer retained for it, and fail the caller as before.
            buffer.release();
            throw e;
        }
    }

    @VisibleForTesting
    Executor getAddEntryBatchingExecutor() {
        return addEntryBatchingExecutor;
    }

    /**
     * An add handed over to the executor, weighing the size of its entry in the handover batch that runs it.
     */
    private final class AddEntryHandover implements BatchingExecutorWrapper.BatchHandover {
        private final ByteBuf buffer;
        private final int numberOfMessages;
        private final AddEntryCallback callback;
        private final Object ctx;
        private final PublishTrace trace;
        private long enqueued;

        AddEntryHandover(ByteBuf buffer, int numberOfMessages, AddEntryCallback callback, Object ctx) {
            this.buffer = buffer;
            this.numberOfMessages = numberOfMessages;
            this.callback = callback;
            this.ctx = ctx;
            trace = PublishTrace.from(ctx);
        }

        @Override
        public void beforeOffer() {
            enqueued = PublishTrace.now(trace);
        }

        @Override
        public void runInBatch(long submitted, long started) {
            if (trace != null) {
                trace.interval(Stage.ML_BATCH_QUEUE, enqueued, System.nanoTime());
                trace.interval(Stage.ML_BATCH_DRAIN_QUEUE, submitted, started);
            }
            addEntry();
        }

        @Override
        public long getWeight() {
            return buffer.readableBytes();
        }

        @Override
        public void run() {
            PublishTrace.finish(trace, Stage.ML_QUEUE, enqueued);
            addEntry();
        }

        private void addEntry() {
            OpAddEntry addOperation = OpAddEntry.createNoRetainBuffer(ManagedLedgerImpl.this, buffer, numberOfMessages,
                    callback, ctx, currentLedgerTimeoutTriggered);
            internalAsyncAddEntry(addOperation);
        }

        /**
         * Fails this add, which will not run because the executor rejected its handover batch.
         */
        void rejected(RuntimeException rejection) {
            buffer.release();
            callback.addFailed(new ManagedLedgerException("Failed to hand the add entry over to the executor",
                    rejection), ctx);
        }
    }

    protected synchronized void internalAsyncAddEntry(OpAddEntry addOperation) {
        if (!beforeAddEntry(addOperation)) {
            return;
        }
        final State state = STATE_UPDATER.get(this);
        if (state.isFenced()) {
            if (!pendingAddEntries.isEmpty() || !addsClosingTheirLedger.isDone()) {
                // The fence deferred the earlier adds until their rollover completion: fail this one after them.
                pendingAddEntries.add(addOperation);
                return;
            }
            addOperation.failed(new ManagedLedgerFencedException());
            return;
        } else if (state == State.Terminated) {
            if (!pendingAddEntries.isEmpty() || !addsClosingTheirLedger.isDone()) {
                // Adds still in flight to the ledger being closed may yet succeed: fail this one after them, so that
                // a writer never sees an add rejected before the earlier ones are confirmed. A producer drops the
                // receipts that arrive after a rejection, and fails the messages they are for.
                pendingAddEntries.add(addOperation);
                return;
            }
            addOperation.failed(new ManagedLedgerTerminatedException("Managed ledger was already terminated"));
            return;
        } else if (state == State.Closed) {
            if (!pendingAddEntries.isEmpty() || !addsClosingTheirLedger.isDone()) {
                // The close of the managed ledger still completes the adds ahead of this one: it fails this one after
                // them, so that a writer never sees an add rejected before the earlier ones are confirmed
                pendingAddEntries.add(addOperation);
                return;
            }
            addOperation.failed(new ManagedLedgerAlreadyClosedException("Managed ledger was already closed"));
            return;
        } else if (state == State.WriteFailed) {
            addOperation.failed(new ManagedLedgerAlreadyClosedException("Waiting to recover from failure"));
            return;
        }
        pendingAddEntries.add(addOperation);

        if (addOperation.trace != null && state != State.LedgerOpened) {
            addOperation.waitingForLedger = true;
            addOperation.ledgerWaitStart = System.nanoTime();
        }
        if (state == State.ClosingLedger || state == State.CreatingLedger) {
            // We don't have a ready ledger to write into
            // We are waiting for a new ledger to be created
            log.debug("Queue addEntry request");
            if (State.CreatingLedger == state) {
                long elapsedMs = System.currentTimeMillis() - this.lastLedgerCreationInitiationTimestamp;
                if (elapsedMs > TimeUnit.SECONDS.toMillis(2 * config.getMetadataOperationsTimeoutSeconds())) {
                    log.info().attr("elapsedMs", elapsedMs)
                        .log("Ledger creation was initiated but it never completed and creation"
                                + " timeout task didn't kick in as well."
                                + " Force to fail the create ledger operation.");
                    this.createComplete(Code.TimeoutException, null, null);
                }
            }
        } else if (state == State.ClosedLedger) {
            // No ledger and no pending operations. Create a new ledger
            if (STATE_UPDATER.compareAndSet(this, State.ClosedLedger, State.CreatingLedger)) {
                log.info("Creating a new ledger");
                this.lastLedgerCreationInitiationTimestamp = System.currentTimeMillis();
                mbean.startDataLedgerCreateOp();
                asyncCreateLedger(bookKeeper, config, digestType, newLedgerCreationCallback(), Collections.emptyMap(),
                        log);
            }
        } else {
            checkArgument(state == State.LedgerOpened, "ledger=%s is not opened", state);

            // Write into lastLedger
            addOperation.setLedger(currentLedger);
            addOperation.setTimeoutTriggered(currentLedgerTimeoutTriggered);

            ++currentLedgerEntries;
            currentLedgerSize += addOperation.data.readableBytes();

            log.debug().attr("ledgerId", currentLedger.getId())
                    .attr("entries", currentLedgerEntries).log("Write into current ledger");

            if (currentLedgerIsFull()) {
                log.debug().attr("ledgerId", currentLedger.getId()).log("Closing current ledger");
                // This entry will be the last added to current ledger
                addOperation.setCloseWhenDone(true);
                STATE_UPDATER.set(this, State.ClosingLedger);
            }
            addOperation.initiate();
        }
        // mark add entry activity
        lastAddEntryTimeMs = System.currentTimeMillis();
    }

    protected void afterFailedAddEntry(int numOfMessages) {
        if (managedLedgerInterceptor == null) {
            return;
        }
        managedLedgerInterceptor.afterFailedAddEntry(numOfMessages);
    }

    protected boolean beforeAddEntry(OpAddEntry addOperation) {
        // if no interceptor, just return true to make sure addOperation will be initiate()
        if (managedLedgerInterceptor == null) {
            return true;
        }
        try {
            long start = PublishTrace.now(addOperation.trace);
            managedLedgerInterceptor.beforeAddEntry(addOperation, addOperation.getNumberOfMessages());
            PublishTrace.finish(addOperation.trace, Stage.ML_INTERCEPTOR_ADD_ENTRY, start);
            return true;
        } catch (Exception e) {
            addOperation.failed(
                    new ManagedLedgerInterceptException("Interceptor managed ledger before add to bookie failed."));
            log.error().exception(e).log("Failed to intercept adding an entry to bookie");
            return false;
        }
    }

    @Override
    public void readyToCreateNewLedger() {
       // only set transition state to ClosedLedger if current state is WriteFailed
       if (STATE_UPDATER.compareAndSet(this, State.WriteFailed, State.ClosedLedger)){
           log.info("Managed ledger is now ready to accept writes again");
       }
    }

    @Override
    public ManagedCursor openCursor(String cursorName) throws InterruptedException, ManagedLedgerException {
        return openCursor(cursorName, InitialPosition.Latest);
    }


    @Override
    public ManagedCursor openCursor(String cursorName, InitialPosition initialPosition)
            throws InterruptedException, ManagedLedgerException {
        return openCursor(cursorName, initialPosition, Collections.emptyMap(), Collections.emptyMap());
    }

    @Override
    public ManagedCursor openCursor(String cursorName, InitialPosition initialPosition, Map<String, Long> properties,
                                    Map<String, String> cursorProperties)
            throws InterruptedException, ManagedLedgerException {
        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedCursor cursor = null;
            ManagedLedgerException exception = null;
        }
        final Result result = new Result();

        asyncOpenCursor(cursorName, initialPosition, properties, cursorProperties, new OpenCursorCallback() {
            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                result.cursor = cursor;
                counter.countDown();
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }

        }, null);

        if (!counter.await(AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during open-cursor operation");
        }

        if (result.exception != null) {
            log.error().exception(result.exception).log("Error adding entry");
            throw result.exception;
        }

        return result.cursor;
    }

    @Override
    public void asyncOpenCursor(final String cursorName, final OpenCursorCallback callback, Object ctx) {
        this.asyncOpenCursor(cursorName, InitialPosition.Latest, callback, ctx);
    }

    @Override
    public void asyncOpenCursor(final String cursorName, final InitialPosition initialPosition,
            final OpenCursorCallback callback, final Object ctx) {
        this.asyncOpenCursor(cursorName, initialPosition, Collections.emptyMap(), Collections.emptyMap(),
                callback, ctx);
    }

    @Override
    public void asyncOpenCursor(final String cursorName, final InitialPosition initialPosition,
            Map<String, Long> properties, Map<String, String> cursorProperties,
            final OpenCursorCallback callback, final Object ctx) {
        asyncOpenCursor(cursorName, initialPosition, properties, cursorProperties, callback, ctx, true);
    }

    private synchronized void asyncOpenCursor(final String cursorName, final InitialPosition initialPosition,
            Map<String, Long> properties, Map<String, String> cursorProperties,
            final OpenCursorCallback callback, final Object ctx, boolean verifyOwnership) {
        try {
            checkManagedLedgerIsOpen();
            checkFenced();
        } catch (ManagedLedgerException e) {
            callback.openCursorFailed(e, ctx);
            return;
        }

        // A cursor whose lazy recovery failed still has its position persisted: recover it again rather than
        // replacing it with a new one. Concurrent opens share any retry already in progress.
        CompletableFuture<ManagedCursor> uninitializedCursor = uninitializedCursors.get(cursorName);
        if (uninitializedCursor == null && failedLazyRecoveryCursors.contains(cursorName)) {
            uninitializedCursor = recoverCursorLazily(cursorName);
        }
        if (uninitializedCursor != null) {
            uninitializedCursor.whenComplete((cursor, error) -> {
                if (error == null) {
                    callback.openCursorComplete(cursor, ctx);
                } else {
                    callback.openCursorFailed(ManagedLedgerException.getManagedLedgerException(
                            FutureUtil.unwrapCompletionException(error)), ctx);
                }
            });
            return;
        }
        ManagedCursor cachedCursor;
        try {
            cachedCursor = getCachedCursor(cursorName);
        } catch (CursorAlreadyClosedException e) {
            callback.openCursorFailed(e, ctx);
            return;
        }
        if (cachedCursor != null) {
            callback.openCursorComplete(cachedCursor, ctx);
            return;
        }

        CompletableFuture<Void> pendingTrim = inFlightTrim;
        boolean waitForTrim = pendingTrim != null && initialPosition == InitialPosition.Earliest
                && hasNoRetainedEntriesForEarliestCursor();
        if (!waitForTrim && verifyOwnership && mlOwnershipChecker != null) {
            checkCursorOwnership(error -> {
                if (error != null) {
                    callback.openCursorFailed(error, ctx);
                    return;
                }
                asyncOpenCursor(cursorName, initialPosition, properties, cursorProperties, callback, ctx, false);
            });
            return;
        }

        // Reserve the name so a same-name Latest open cannot overtake a waiting Earliest open.
        log.debug().attr("cursorName", cursorName).log("Creating new cursor");
        CompletableFuture<ManagedCursor> cursorFuture = new CompletableFuture<>();
        uninitializedCursors.put(cursorName, cursorFuture);
        if (waitForTrim) {
            // Check ownership after the first retained position stabilizes, even on trim rollback.
            pendingTrim.whenComplete((ignored, error) -> checkCursorOwnership(failure ->
                    initializeNewCursor(cursorName, initialPosition, properties, cursorProperties,
                            callback, ctx, cursorFuture, failure)));
            return;
        }
        initializeNewCursor(cursorName, initialPosition, properties, cursorProperties,
                callback, ctx, cursorFuture, null);
    }

    private void checkCursorOwnership(Consumer<ManagedLedgerException> onChecked) {
        if (mlOwnershipChecker == null) {
            onChecked.accept(null);
            return;
        }
        FutureUtil.supplySafely(mlOwnershipChecker).whenComplete((owned, error) -> {
            if (error != null) {
                onChecked.accept(ManagedLedgerException.getManagedLedgerException(
                        FutureUtil.unwrapCompletionException(error)));
            } else if (!Boolean.TRUE.equals(owned)) {
                onChecked.accept(new ManagedLedgerFencedException(
                        "Managed ledger " + name + " is not owned by this broker"));
            } else {
                onChecked.accept(null);
            }
        });
    }

    private void initializeNewCursor(final String cursorName, final InitialPosition initialPosition,
            Map<String, Long> properties, Map<String, String> cursorProperties,
            final OpenCursorCallback callback, final Object ctx,
            final CompletableFuture<ManagedCursor> cursorFuture, ManagedLedgerException failure) {
        synchronized (this) {
            if (uninitializedCursors.get(cursorName) != cursorFuture || cursorFuture.isDone()) {
                return;
            }
            ManagedCursorImpl createdCursor = null;
            if (failure == null) {
                try {
                    checkManagedLedgerIsOpen();
                    checkFenced();
                    createdCursor = createCursor(bookKeeper, cursorName);
                } catch (Throwable error) {
                    failure = ManagedLedgerException.getManagedLedgerException(error);
                }
            }
            if (failure != null) {
                uninitializedCursors.remove(cursorName, cursorFuture);
            } else {
                final ManagedCursorImpl cursor = createdCursor;
                long startTimeInit = System.currentTimeMillis();
                AtomicBoolean initializationCallbackEntered = new AtomicBoolean();
                AtomicReference<Position> persistedInitialPosition = new AtomicReference<>();
                VoidCallback initializationCallback = new VoidCallback() {
                    @Override
                    public void operationComplete() {
                        synchronized (ManagedLedgerImpl.this) {
                            if (uninitializedCursors.get(cursorName) != cursorFuture || cursorFuture.isDone()) {
                                return;
                            }
                            initializationCallbackEntered.set(true);
                            log.info().attr("cursor", cursor)
                                    .attr("cost ms", System.currentTimeMillis() - startTimeInit)
                                    .log("Opened new cursor");
                            cursor.setActive();
                            if (!cursor.isRecoveredFromExistingCursor()) {
                                // Keep the persisted Earliest position across trim rollback. For Latest, skip
                                // entries written while the cursor was being created.
                                cursor.initializeCursorPosition(InitialPosition.Earliest == initialPosition
                                        ? getPositionAndCounter(persistedInitialPosition.get())
                                        : getLastPositionAndCounter());
                            }
                            addCursor(cursor);
                            if (!uninitializedCursors.remove(cursorName, cursorFuture)) {
                                return;
                            }
                        }
                        cursorFuture.complete(cursor);
                        callback.openCursorComplete(cursor, ctx);
                    }

                    @Override
                    public void operationFailed(ManagedLedgerException exception) {
                        synchronized (ManagedLedgerImpl.this) {
                            if (!uninitializedCursors.remove(cursorName, cursorFuture)) {
                                return;
                            }
                            initializationCallbackEntered.set(true);
                        }
                        log.warn().attr("cursor", cursor).log("Failed to open cursor");
                        cursorFuture.completeExceptionally(exception);
                        callback.openCursorFailed(exception, ctx);
                    }
                };
                try {
                    Position position = InitialPosition.Earliest == initialPosition
                            ? getFirstPosition() : getLastPosition();
                    persistedInitialPosition.set(position);
                    cursor.initialize(position, properties, cursorProperties, initializationCallback);
                } catch (Throwable error) {
                    if (initializationCallbackEntered.get()) {
                        // Do not reinterpret a callback or post-persistence initialization error
                        // as a new failed open.
                        throw error;
                    }
                    initializationCallback.operationFailed(ManagedLedgerException.getManagedLedgerException(error));
                }
                return;
            }
        }
        cursorFuture.completeExceptionally(failure);
        callback.openCursorFailed(failure, ctx);
    }

    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
        return new ManagedCursorImpl(bookKeeper, this, cursorName);
    }

    @Override
    public synchronized void asyncDeleteCursor(final String consumerName, final DeleteCursorCallback callback,
            final Object ctx) {
        final ManagedCursorImpl cursor = (ManagedCursorImpl) cursors.get(consumerName);
        if (cursor == null) {
            callback.deleteCursorFailed(new ManagedLedgerException.CursorNotFoundException("ManagedCursor not found: "
                    + consumerName), ctx);
            return;
        }

        // Non-durable cursors can be closed and removed immediately
        if (!cursor.isDurable()) {
            try {
                cursor.close();
            } catch (Exception e) {
                log.warn().attr("cursorName", consumerName).exception(e).log("Failed to close non-durable cursor");
            }
            // close() can miss an activation that registered the cursor but has not published its active flag yet.
            cursor.setAlwaysInactive();
            cursors.removeCursor(consumerName);
            callback.deleteCursorComplete(ctx);
            return;
        }

        // Cursor ledger cleanup can already have set DeletingFailed while the metadata delete is still finishing.
        // Join that delete until it has removed the cursor or released the name for a retry.
        CompletableFuture<Void> pendingDelete = deletingCursors.get(consumerName);
        if (pendingDelete != null) {
            log.debug().attr("cursorName", consumerName).log("Cursor is already being deleted");
            pendingDelete.whenComplete((__, ex) -> notifyDeleteCursorCallback(consumerName, callback, ctx, ex));
            return;
        }
        if (state == State.Fenced) {
            callback.deleteCursorFailed(new ManagedLedgerFencedException(), ctx);
            return;
        }
        // Register the delete before waiting for a previous PUT. Closing the ledger must include both.
        if (state == State.Closed || !beginCursorMetadataOperation()) {
            callback.deleteCursorFailed(new ManagedLedgerAlreadyClosedException("Managed ledger is closed"), ctx);
            return;
        }
        cursor.setInactive();
        ManagedCursorImpl.State beforeChangingState = cursor.changeStateToDeletingIfNotDeleted();
        CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
        deletingCursors.put(consumerName, deleteFuture);

        // Remove the metadata before the cursor ledger. Old writes must finish before another
        // cursor can reuse the same name and metadata version.
        var removal = new MetaStoreCallback<Void>() {
            private void submit() {
                // A previous PUT can delay submission until another owner has taken over. Serialize
                // the recheck and submission with setFenced(), just as for an immediate delete.
                synchronized (ManagedLedgerImpl.this) {
                    if (state != State.Fenced) {
                        store.asyncRemoveCursor(name, consumerName, this);
                        return;
                    }
                }
                fail(new ManagedLedgerFencedException());
            }

            @Override
            public void operationComplete(Void result, Stat stat) {
                // Finish any concurrent activation before reusing the name. A failed delete can still reopen.
                cursor.setAlwaysInactive();
                cursor.asyncDeleteCursorLedger();
                synchronized (ManagedLedgerImpl.this) {
                    // A new cursor with this name must never see the previous cursor's pending delete.
                    if (cursors.get(consumerName) == cursor) {
                        cursors.removeCursor(consumerName);
                    }
                    deletingCursors.remove(consumerName, deleteFuture);
                }
                endCursorMetadataOperation();
                cursor.failPendingMarkDeletesOnDelete();

                try {
                    trimConsumedLedgersInBackground();
                } catch (RejectedExecutionException e) {
                    // The metadata deletion already succeeded even if the BookKeeper worker has shut down.
                    log.debug().attr("cursorName", consumerName).exception(e)
                            .log("Trim rejected after cursor deletion");
                }

                log.info().attr("cursorName", consumerName).log("Deleted cursor");
                try {
                    notifyDeleteCursorCallback(consumerName, callback, ctx, null);
                } finally {
                    deleteFuture.complete(null);
                }
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                fail(e);
            }

            private void fail(ManagedLedgerException e) {
                // Drain only writes queued before deletion. Reopening admits new writes immediately.
                cursor.failPendingMarkDeletesOnDelete();
                boolean reopened = cursor.reopenAfterFailedDeletion(beforeChangingState);
                synchronized (ManagedLedgerImpl.this) {
                    deletingCursors.remove(consumerName, deleteFuture);
                }
                endCursorMetadataOperation();
                if (!reopened) {
                    // Unload skips normal cursor cleanup in the DeletingFailed state.
                    cursor.closeReadOnlyCursorLedger();
                }
                try {
                    notifyDeleteCursorCallback(consumerName, callback, ctx, e);
                } finally {
                    deleteFuture.completeExceptionally(e);
                }
            }
        };
        cursor.drainMetadataWrites().thenRun(removal::submit);
    }

    boolean beginCursorMetadataOperation() {
        synchronized (cursorMetadataLock) {
            if (cursorMetadataDrained != null) {
                return false;
            }
            cursorMetadataOperations++;
            return true;
        }
    }

    void endCursorMetadataOperation() {
        CompletableFuture<Void> drained;
        synchronized (cursorMetadataLock) {
            drained = --cursorMetadataOperations == 0 ? cursorMetadataDrained : null;
        }
        if (drained != null) {
            drained.complete(null);
        }
    }

    private CompletableFuture<Void> stopCursorMetadataOperations() {
        synchronized (cursorMetadataLock) {
            if (cursorMetadataDrained == null) {
                cursorMetadataDrained = cursorMetadataOperations == 0
                        ? CompletableFuture.completedFuture(null) : new CompletableFuture<>();
            }
            return cursorMetadataDrained;
        }
    }

    private void notifyDeleteCursorCallback(String cursorName, DeleteCursorCallback callback, Object ctx,
                                            @Nullable Throwable error) {
        try {
            if (error == null) {
                callback.deleteCursorComplete(ctx);
            } else {
                callback.deleteCursorFailed(ManagedLedgerException.getManagedLedgerException(
                        FutureUtil.unwrapCompletionException(error)), ctx);
            }
        } catch (RuntimeException e) {
            // A throwing callback must not prevent other callers from receiving the same delete result.
            log.warn().attr("cursorName", cursorName).exception(e).log("Delete cursor callback failed");
        }
    }

    @Override
    public void deleteCursor(String name) throws InterruptedException, ManagedLedgerException {
        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
        }
        final Result result = new Result();

        asyncDeleteCursor(name, new DeleteCursorCallback() {
            @Override
            public void deleteCursorComplete(Object ctx) {
                counter.countDown();
            }

            @Override
            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }

        }, null);

        if (!counter.await(AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during delete-cursors operation");
        }

        if (result.exception != null) {
            log.error().exception(result.exception).log("Deleting cursor");
            throw result.exception;
        }
    }

    @Override
    public ManagedCursor newNonDurableCursor(Position startCursorPosition) throws ManagedLedgerException {
        return newNonDurableCursor(
            startCursorPosition,
            "non-durable-cursor-" + UUID.randomUUID());
    }

    @Override
    public ManagedCursor newNonDurableCursor(Position startPosition, String subscriptionName)
            throws ManagedLedgerException {
        return newNonDurableCursor(startPosition, subscriptionName, InitialPosition.Latest, false);
    }

    private ManagedCursor getCachedCursor(String cursorName) throws CursorAlreadyClosedException {
        ManagedCursor cachedCursor = cursors.get(cursorName);
        if (cachedCursor instanceof ManagedCursorImpl cursor) {
            if (cursor.isMarkedForDeletion()) {
                throw new CursorAlreadyClosedException("Cursor is being deleted: " + cursorName);
            }
            log.debug().attr("cursor", cachedCursor).log("Cursor was already created");
        }
        return cachedCursor;
    }

    @Override
    public ManagedCursor newNonDurableCursor(Position startCursorPosition, String cursorName,
                                             InitialPosition initialPosition, boolean isReadCompacted)
            throws ManagedLedgerException {
        Objects.requireNonNull(cursorName, "cursor name can't be null");
        checkManagedLedgerIsOpen();
        checkFenced();

        ManagedCursor cachedNonDurableCursor = getCachedCursor(cursorName);
        if (cachedNonDurableCursor != null) {
            return cachedNonDurableCursor;
        }

        // The backlog of a non-durable cursor could be incorrect if the cursor is created before `internalTrimLedgers`
        // and added to the managed ledger after `internalTrimLedgers`.
        // For more details, see https://github.com/apache/pulsar/pull/23951.
        synchronized (this) {
            checkManagedLedgerIsOpen();
            checkFenced();
            cachedNonDurableCursor = getCachedCursor(cursorName);
            if (cachedNonDurableCursor != null) {
                return cachedNonDurableCursor;
            }

            NonDurableCursorImpl cursor = new NonDurableCursorImpl(bookKeeper, this, cursorName,
                    startCursorPosition, initialPosition, isReadCompacted);
            cursor.setActive();
            log.info().attr("cursor", cursor).log("Opened new cursor");
            addCursor(cursor);
            return cursor;
        }
    }

    @Override
    public ManagedCursorContainer getCursors() {
        return cursors;
    }

    @Override
    public ActiveManagedCursorContainer getActiveCursors() {
        return activeCursors;
    }

    /**
     * Tells whether the managed ledger has any active-cursor registered.
     *
     * @return true if at least a cursor exists
     */
    public boolean hasActiveCursors() {
        // Use hasCursors instead of isEmpty because isEmpty does not take into account non-durable cursors
        return !activeCursors.isEmpty();
    }

    @Override
    public long getNumberOfEntries() {
        return NUMBER_OF_ENTRIES_UPDATER.get(this);
    }

    @Override
    public long getNumberOfActiveEntries() {
        long totalEntries = getNumberOfEntries();
        Position pos = cursors.getSlowestCursorPosition();
        if (pos == null) {
            // If there are no consumers, there are no active entries
            return 0;
        } else {
            // The slowest consumer will be in the first ledger in the list. We need to subtract the entries it has
            // already consumed in order to get the active entries count.
            return totalEntries - (pos.getEntryId() + 1);
        }
    }

    @Override
    public long getTotalSize() {
        return TOTAL_SIZE_UPDATER.get(this);
    }

    @Override
    public long getEstimatedBacklogSize() {

        Position pos = getMarkDeletePositionOfSlowestConsumer();

        while (true) {
            if (pos == null) {
                return 0;
            }
            long size = 0;
            final long slowestConsumerLedgerId = pos.getLedgerId();

            // Subtract size of ledgers that were already fully consumed but not trimmed yet
            synchronized (this) {
                size = getTotalSize();
                size -= ledgers.values().stream().filter(li -> li.getLedgerId() < slowestConsumerLedgerId)
                        .mapToLong(LedgerInfo::getSize).sum();
            }

            LedgerInfo ledgerInfo = null;
            synchronized (this) {
                ledgerInfo = ledgers.get(pos.getLedgerId());
            }
            if (ledgerInfo == null) {
                // ledger was removed
                if (pos.compareTo(getMarkDeletePositionOfSlowestConsumer()) == 0) {
                    // position still has not moved
                    return size;
                }
                // retry with new slowest consumer
                pos = getMarkDeletePositionOfSlowestConsumer();
                continue;
            }

            long numEntries = pos.getEntryId();
            if (ledgerInfo.getEntries() == 0) {
                size -= consumedLedgerSize(currentLedgerSize, currentLedgerEntries, numEntries);
                return size;
            } else {
                size -= consumedLedgerSize(ledgerInfo.getSize(), ledgerInfo.getEntries(), numEntries);
                return size;
            }
        }
    }

    @Override
    public CompletableFuture<Long> getEarliestMessagePublishTimeInBacklog() {
        Position pos = getMarkDeletePositionOfSlowestConsumer();

        return getEarliestMessagePublishTimeOfPos(pos);
    }

    private CompletableFuture<Long> getEarliestMessagePublishTimeOfPos(Position pos) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        if (pos == null) {
            future.complete(0L);
            return future;
        }
        Position nextPos = getNextValidPosition(pos);

        if (nextPos.compareTo(lastConfirmedEntry) > 0) {
            return CompletableFuture.completedFuture(-1L);
        }

        asyncReadEntry(nextPos, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    long entryTimestamp = entry.getEntryTimestamp();
                    future.complete(entryTimestamp);
                } catch (Exception e) {
                    log.error().attr("position", nextPos).exception(e)
                            .log("Error deserializing message for message position");
                    future.completeExceptionally(e);
                } finally {
                    entry.release();
                }
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                log.error().attr("position", nextPos).exception(exception).log("Error read entry for position");
                future.completeExceptionally(exception);
            }

            @Override
            public String toString() {
                return String.format("ML [%s] get earliest message publish time of pos",
                        ManagedLedgerImpl.this.name);
            }
        }, null);

        return future;
    }

    /**
     * Get estimated backlog size from a specific position.
     */
    public long getEstimatedBacklogSize(Position pos) {
        if (pos == null) {
            return 0;
        }
        return estimateBacklogFromPosition(pos);
    }

    long estimateBacklogFromPosition(Position pos) {
        synchronized (this) {
            long sizeBeforePosLedger = ledgers.headMap(pos.getLedgerId()).values()
                    .stream().mapToLong(LedgerInfo::getSize).sum();
            LedgerInfo ledgerInfo = ledgers.get(pos.getLedgerId());
            long sizeAfter = getTotalSize() - sizeBeforePosLedger;
            if (ledgerInfo == null) {
                return sizeAfter;
            } else if (currentLedger != null && pos.getLedgerId() == currentLedger.getId()) {
                return sizeAfter - consumedLedgerSize(currentLedgerSize, currentLedgerEntries, pos.getEntryId());
            } else {
                return sizeAfter - consumedLedgerSize(ledgerInfo.getSize(), ledgerInfo.getEntries(), pos.getEntryId());
            }
        }
    }

    static long consumedLedgerSize(long ledgerSize, long ledgerEntries, long consumedEntries) {
        if (ledgerEntries <= 0) {
            return 0;
        }
        if (ledgerEntries <= (consumedEntries + 1)) {
            return ledgerSize;
        } else {
            long averageSize = ledgerSize / ledgerEntries;
            return consumedEntries >= 0 ? (consumedEntries + 1) * averageSize : 0;
        }
    }

    public CompletableFuture<Position> asyncMigrate() {
        final Migration attempt;
        synchronized (this) {
            if (state.isFenced()) {
                return CompletableFuture.failedFuture(new ManagedLedgerFencedException());
            }
            if (state == State.Closed) {
                return CompletableFuture.failedFuture(
                        new ManagedLedgerAlreadyClosedException("Managed ledger is already closed"));
            }
            if (migration != null) {
                return migration.result.copy();
            }
            if (isMigrated()) {
                return CompletableFuture.completedFuture(lastConfirmedEntry);
            }
            attempt = migration = new Migration();
        }

        try {
            asyncTerminate(attempt, null);
        } catch (Throwable t) {
            attempt.fail(t);
        }
        return attempt.result.copy();
    }

    private final class Migration implements TerminateCallback {
        private final CompletableFuture<Position> result = new CompletableFuture<>();
        // Guarded by the managed ledger monitor. Only this termination attempt may store our marker.
        private CompletableFuture<Position> termination;

        @Override
        public void terminateComplete(Position position, Object ctx) {
            if (isMigrated()) {
                complete(position);
                return;
            }

            // The ledger was already terminated or its termination write had already been submitted.
            asyncSetProperty(MIGRATION_STATE_PROPERTY, Boolean.TRUE.toString(), new UpdatePropertiesCallback() {
                @Override
                public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                    if (properties.containsKey(MIGRATION_STATE_PROPERTY)) {
                        complete(position);
                    } else {
                        fail(new ManagedLedgerException("Migration marker was not stored"));
                    }
                }

                @Override
                public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                    fail(exception);
                }
            }, null);
        }

        @Override
        public void terminateFailed(ManagedLedgerException exception, Object ctx) {
            fail(exception);
        }

        private void clear() {
            synchronized (ManagedLedgerImpl.this) {
                if (migration == this) {
                    migration = null;
                }
            }
        }

        private void fail(Throwable error) {
            clear();
            result.completeExceptionally(error);
        }

        private void complete(Position position) {
            migrated = true;
            clear();
            log.info().attr("position", position).log("Topic successfully terminated and migrated");
            result.complete(position);
        }
    }

    @Override
    public CompletableFuture<Void> asyncAddLedgerProperty(long ledgerId, String key, String value) {
        if (state.isFenced()) {
            return CompletableFuture.failedFuture(new ManagedLedgerFencedException());
        }
        LedgerInfo li = ledgers.get(ledgerId);
        if (li == null) {
            return CompletableFuture.failedFuture(new ManagedLedgerNotFoundException("Ledger not found"));
        }

        CompletableFuture<Void> f = new CompletableFuture<>();
        transformLedgerInfo(ledgerId,
                oldInfo -> {
                    Map<String, String> newPropertiesMap = new HashMap<>();
                    for (int i = 0; i < oldInfo.getPropertiesCount(); i++) {
                        KeyValue kv = oldInfo.getPropertyAt(i);
                        newPropertiesMap.put(kv.getKey(), kv.getValue());
                    }
                    newPropertiesMap.put(key, value);
                    List<KeyValue> newProperties = newPropertiesMap.entrySet().stream()
                            .map(e -> new KeyValue().setKey(e.getKey()).setValue(e.getValue())).toList();
                    LedgerInfo copy = new LedgerInfo();
                    copy.copyFrom(oldInfo);
                    copy.clearProperties();
                    copy.addAllProperties(newProperties);
                    return copy;
                })
                .thenAccept(v -> f.complete(null))
                .exceptionally(t -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(t);
                    if (cause instanceof OffloadConflict) {
                        f.completeExceptionally(new ManagedLedgerNotFoundException(cause.getMessage()));
                    } else {
                        f.completeExceptionally(cause);
                    }
                    return null;
                });
        return f;
    }

    @Override
    public CompletableFuture<Void> asyncRemoveLedgerProperty(long ledgerId, String key) {
        if (state.isFenced()) {
            return CompletableFuture.failedFuture(new ManagedLedgerFencedException());
        }
        LedgerInfo li = ledgers.get(ledgerId);
        if (li == null) {
            return CompletableFuture.failedFuture(new ManagedLedgerNotFoundException("Ledger not found"));
        }

        CompletableFuture<Void> f = new CompletableFuture<>();
        transformLedgerInfo(ledgerId,
                oldInfo -> {
                    Map<String, String> newPropertiesMap = new HashMap<>();
                    for (int i = 0; i < oldInfo.getPropertiesCount(); i++) {
                        KeyValue kv = oldInfo.getPropertyAt(i);
                        newPropertiesMap.put(kv.getKey(), kv.getValue());
                    }
                    newPropertiesMap.remove(key);
                    List<KeyValue> newProperties = newPropertiesMap.entrySet().stream()
                            .map(e -> new KeyValue().setKey(e.getKey()).setValue(e.getValue())).toList();
                    LedgerInfo copy = new LedgerInfo();
                    copy.copyFrom(oldInfo);
                    copy.clearProperties();
                    copy.addAllProperties(newProperties);
                    return copy;
                })
                .thenAccept(v -> f.complete(null))
                .exceptionally(t -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(t);
                    if (cause instanceof OffloadConflict) {
                        f.completeExceptionally(new ManagedLedgerNotFoundException(cause.getMessage()));
                    } else {
                        f.completeExceptionally(cause);
                    }
                    return null;
                });
        return f;
    }

    @Override
    public CompletableFuture<String> asyncGetLedgerProperty(long ledgerId, String key) {
        if (state.isFenced()) {
            return FutureUtil.failedFuture(new ManagedLedgerFencedException());
        }
        LedgerInfo li = ledgers.get(ledgerId);
        if (li == null) {
            return FutureUtil.failedFuture(new ManagedLedgerNotFoundException("Ledger not found"));
        }
        if (li.getPropertiesCount() <= 0) {
            return CompletableFuture.completedFuture(null);
        }
        for (int i = 0; i < li.getPropertiesCount(); i++) {
            KeyValue kv = li.getPropertyAt(i);
            if (kv.getKey().equals(key)) {
                return CompletableFuture.completedFuture(kv.getValue());
            }
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void asyncTerminate(TerminateCallback callback, Object ctx) {
        CompletableFuture<Position> result;
        LedgerHandle ledgerToClose = null;
        boolean recoverLedger = false;
        boolean retryMetadata = false;
        synchronized (this) {
            if (state.isFenced()) {
                result = CompletableFuture.failedFuture(new ManagedLedgerFencedException());
            } else if (state == State.Terminated && terminationFuture == null) {
                // The terminated position was recovered from metadata, so no persistence is in flight.
                result = CompletableFuture.completedFuture(lastConfirmedEntry);
            } else if (terminationFuture != null && !terminationFuture.isCompletedExceptionally()) {
                result = terminationFuture;
            } else if (state == State.Closed) {
                result = CompletableFuture.failedFuture(
                        new ManagedLedgerAlreadyClosedException("Managed ledger is closed"));
            } else {
                // A failed attempt can be retried, but keep rejecting writes while closing and persisting again.
                result = terminationFuture = new CompletableFuture<>();
                state = State.Terminated;
                retryMetadata = terminationPositionReady;
                if (!retryMetadata) {
                    ledgerToClose = currentLedger;
                    recoverLedger = terminationLedgerCloseFailed;
                }
            }
            if (migration != null && callback == migration) {
                migration.termination = result;
            }
        }
        result.whenComplete((position, error) -> {
            try {
                if (error != null) {
                    callback.terminateFailed(ManagedLedgerException.getManagedLedgerException(error), ctx);
                } else {
                    callback.terminateComplete(position, ctx);
                }
            } catch (Throwable t) {
                log.error().exception(t).log("Managed ledger termination callback failed");
            }
        });
        if (retryMetadata) {
            storeTerminatedPosition(result);
            return;
        }
        if (ledgerToClose == null) {
            return;
        }

        log.info("Terminating managed ledger");
        LedgerHandle lh = ledgerToClose;
        if (recoverLedger) {
            try {
                recoverLedgerToTerminate(lh, result);
            } catch (Throwable t) {
                result.completeExceptionally(ManagedLedgerException.getManagedLedgerException(t));
            }
            return;
        }
        log.debug().attr("ledgerId", lh.getId()).log("Closing current writing ledger");

        mbean.startDataLedgerCloseOp();
        try {
            lh.asyncClose((rc, lh1, ctx1) -> {
                log.debug().attr("ledgerId", lh.getId()).attr("rc", rc).log("Close complete for ledger");
                mbean.endDataLedgerCloseOp();
                if (rc != BKException.Code.OK) {
                    failTerminationClose(result, createManagedLedgerException(rc));
                } else {
                    synchronized (ManagedLedgerImpl.this) {
                        lastConfirmedEntry = PositionFactory.create(lh.getId(), lh.getLastAddConfirmed());
                        updateClosedLedgerInfo(lh, lh.getLastAddConfirmed(), false);
                        terminationPositionReady = true;
                    }
                    storeTerminatedPosition(result);
                }
            }, null);
        } catch (Throwable t) {
            mbean.endDataLedgerCloseOp();
            failTerminationClose(result, ManagedLedgerException.getManagedLedgerException(t));
        }
    }

    private void failTerminationClose(CompletableFuture<Position> result, ManagedLedgerException failure) {
        synchronized (this) {
            terminationLedgerCloseFailed = true;
        }
        result.completeExceptionally(failure);
    }

    /**
     * Recovers the current ledger after its close failed while terminating. The write handle would only replay that
     * failure, while opening the ledger with recovery fences it and closes its metadata. Like for a terminated managed
     * ledger reopened from its metadata, the recovered handle becomes the current ledger, so that closing the managed
     * ledger does not replay the failed close either.
     */
    private void recoverLedgerToTerminate(LedgerHandle failedLedger, CompletableFuture<Position> result) {
        long ledgerId = failedLedger.getId();
        log.info().attr("ledgerId", ledgerId)
                .log("Recovering the current ledger, whose close failed while terminating");
        OpenCallback opencb = (rc, recovered, ignoredCtx) -> {
            if (rc != BKException.Code.OK) {
                log.warn().attr("ledgerId", ledgerId).attr("status", BKException.getMessage(rc))
                        .log("Failed to recover the current ledger while terminating");
                result.completeExceptionally(createManagedLedgerException(rc));
                return;
            }
            boolean adopted = false;
            boolean hasNewEntries = false;
            synchronized (ManagedLedgerImpl.this) {
                if (state == State.Terminated) {
                    adopted = true;
                    currentLedger = recovered;
                    hasTerminationReadHandle = true;
                    terminationLedgerCloseFailed = false;
                    long lastAddConfirmed = recovered.getLastAddConfirmed();
                    hasNewEntries = lastAddConfirmed >= 0
                            && lastConfirmedEntry.compareTo(ledgerId, lastAddConfirmed) < 0;
                    lastConfirmedEntry = PositionFactory.create(ledgerId, lastAddConfirmed);
                    updateClosedLedgerInfo(recovered, lastAddConfirmed, false);
                    terminationPositionReady = true;
                }
            }
            if (!adopted) {
                // Closed or fenced meanwhile, which storing the terminated position reports
                recovered.closeAsync().whenComplete((ignore, e) -> {
                    if (e != null) {
                        log.debug().attr("ledgerId", ledgerId).exceptionMessage(e)
                                .log("Error when closing the recovered handle of the current ledger");
                    }
                });
            }
            storeTerminatedPosition(result);
            if (hasNewEntries) {
                notifyCursors();
            }
        };
        bookKeeper.newOpenLedgerOp()
                .withRecovery(true)
                .withLedgerId(ledgerId)
                .withDigestType(config.getDigestType())
                .withPassword(config.getPassword())
                .withKeepUpdateMetadata(true)
                .withLoggerContext(log)
                .withOrderingKey(name)
                .execute()
                .whenComplete((rh, ex) -> completeOpenCallback(log, ledgerId, opencb, rh, ex));
    }

    /**
     * Stores the terminated position in the metadata, once no other update of the ledgers list is in flight. The
     * terminate does not wait for a ledger rollover in progress, so its update has to be serialized with the one of
     * the rollover through the metadata mutex, or one of the two fails on the expected version and fences the managed
     * ledger.
     */
    private void storeTerminatedPosition(CompletableFuture<Position> terminationResult) {
        ManagedLedgerInfo info = null;
        Stat version = null;
        Position position = null;
        ManagedLedgerException failure = null;
        Map<String, String> propertiesSnapshot = null;
        boolean finishMigration = false;
        synchronized (this) {
            if (state != State.Terminated) {
                // Closed or fenced while waiting for the metadata mutex.
                failure = state.isFenced() ? new ManagedLedgerFencedException()
                        : new ManagedLedgerAlreadyClosedException("Managed ledger was closed while terminating");
            } else if (metadataMutex.tryLock()) {
                try {
                    if (migration == null || migration.termination != terminationResult) {
                        info = getManagedLedgerInfo();
                    } else {
                        Map<String, String> properties = new HashMap<>(propertiesMap);
                        properties.put(MIGRATION_STATE_PROPERTY, Boolean.TRUE.toString());
                        info = buildManagedLedgerInfo(ledgers, properties);
                        finishMigration = properties.containsKey(MIGRATION_STATE_PROPERTY);
                        propertiesSnapshot = new ConcurrentHashMap<>(properties);
                    }
                    if (pendingEmptyLedger != null) {
                        info.addLedgerInfo().copyFrom(pendingEmptyLedger);
                    }
                    position = lastConfirmedEntry;
                    setTerminatedPosition(info, position);
                    version = ledgersStat;
                } catch (Throwable t) {
                    metadataMutex.unlock();
                    failure = ManagedLedgerException.getManagedLedgerException(t);
                }
            }
        }
        if (failure != null) {
            terminationResult.completeExceptionally(failure);
            return;
        }
        if (info == null) {
            // Wait for the other update to complete: its callback brings the ledgers list and its version up to date
            try {
                scheduledExecutor.schedule(() -> storeTerminatedPosition(terminationResult),
                        100, TimeUnit.MILLISECONDS);
            } catch (Throwable t) {
                terminationResult.completeExceptionally(ManagedLedgerException.getManagedLedgerException(t));
            }
            return;
        }

        Position terminatedPosition = position;
        Map<String, String> committedProperties = propertiesSnapshot;
        boolean migrationCompleted = finishMigration;
        AtomicBoolean completed = new AtomicBoolean();
        MetaStoreCallback<Void> callback = new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat stat) {
                if (!completed.compareAndSet(false, true)) {
                    return;
                }
                ledgersStat = stat;
                // Publish the same list for subsequent metadata updates only after termination succeeds.
                restorePendingEmptyLedger();
                persistedTerminationPosition = terminatedPosition;
                if (committedProperties != null) {
                    propertiesMap = committedProperties;
                }
                metadataMutex.unlock();
                log.info().attr("lastConfirmedEntry", lastConfirmedEntry).log("Terminated managed ledger");
                // Complete on the managed ledger executor, after the adds confirmed before the close, which complete
                // there too: the caller may disconnect the writers, which must not miss the confirmation of an add
                Runnable complete = () -> {
                    if (migrationCompleted) {
                        migrated = true;
                    }
                    terminationResult.complete(terminatedPosition);
                    // A caught-up cursor can be waiting for an add that will never come. Publish completion
                    // first so a read registering concurrently either sees it or gets this notification.
                    notifyCursors();
                };
                try {
                    executor.execute(complete);
                } catch (RejectedExecutionException e) {
                    complete.run();
                }
                // Queue automatic offload after completion so manual offloads waiting for termination run first.
                maybeOffloadInBackground(AUTOMATIC_OFFLOAD_TRIGGER);
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                if (!completed.compareAndSet(false, true)) {
                    return;
                }
                log.error().exceptionMessage(e).log("Failed to terminate managed ledger");
                try {
                    handleBadVersion(e);
                } finally {
                    metadataMutex.unlock();
                    terminationResult.completeExceptionally(new ManagedLedgerException(e));
                }
            }
        };
        try {
            store.asyncUpdateLedgerIds(name, info, version, callback);
        } catch (Throwable t) {
            callback.operationFailed(t instanceof MetaStoreException e ? e : new MetaStoreException(t));
        }
    }

    @Override
    public Position terminate() throws InterruptedException, ManagedLedgerException {
        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            Position lastPosition = null;
            ManagedLedgerException exception = null;
        }
        final Result result = new Result();

        asyncTerminate(new TerminateCallback() {
            @Override
            public void terminateComplete(Position lastPosition, Object ctx) {
                result.lastPosition = lastPosition;
                counter.countDown();
            }

            @Override
            public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }

        }, null);

        if (!counter.await(AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during managed ledger terminate");
        }

        if (result.exception != null) {
            log.error().exception(result.exception).log("Error terminating managed ledger");
            throw result.exception;
        }

        return result.lastPosition;
    }

    @Override
    public boolean isTerminated() {
        return state == State.Terminated;
    }

    @Override
    public boolean isTerminationComplete() {
        if (!isTerminated()) {
            return false;
        }
        // A ledger reopened with a terminated position has no in-memory termination attempt.
        CompletableFuture<Position> termination = terminationFuture;
        return termination == null || (termination.isDone() && !termination.isCompletedExceptionally());
    }

    @Override
    public boolean isMigrated() {
        // The property API can remove the marker after migration completes.
        return migrated && propertiesMap.containsKey(MIGRATION_STATE_PROPERTY);
    }

    @Override
    public void close() throws InterruptedException, ManagedLedgerException {
        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
        }
        final Result result = new Result();

        asyncClose(new CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
                counter.countDown();
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                counter.countDown();
            }

        }, null);

        if (!counter.await(AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during managed ledger close");
        }

        if (result.exception != null) {
            log.error().exception(result.exception).log("Error closing managed ledger");
            throw result.exception;
        }
    }

    @Override
    public synchronized void asyncClose(final CloseCallback callback, final Object ctx) {
        State state = STATE_UPDATER.get(this);
        if (state.isFenced()) {
            cancelScheduledTasks();
            factory.close(this);
            invalidateAllReadHandles();
            closeReadOnlyCursorLedgers();
            if (hasTerminationReadHandle) {
                closeReadHandleAsync(currentLedger, log);
            }
            callback.closeFailed(new ManagedLedgerFencedException(), ctx);
            return;
        } else if (state == State.Closed) {
            if (closeResult.isDone()) {
                log.debug("Ignoring request to close a closed managed ledger");
                callback.closeComplete(ctx);
            } else {
                // The close in progress still completes or fails the pending adds: report its result, and not before it
                log.debug("Joining the close in progress of the managed ledger");
                notifyCloseResult(closeResult, callback, ctx);
            }
            return;
        }

        log.info("Closing managed ledger");

        Futures.CloseFuture result = new Futures.CloseFuture();
        closeResult = new Futures.CloseFuture();
        notifyCloseResult(closeResult, callback, ctx);
        // Stop accepting metadata writes after the cursors have submitted their final positions. A failed
        // close must also wait for the remaining operations before the factory can reuse this name.
        result.whenComplete((__, error) -> stopCursorMetadataOperations().thenRun(() -> {
            factory.close(this);
            if (error == null) {
                closeResult.complete(null);
            } else {
                closeResult.completeExceptionally(error);
            }
        }));
        STATE_UPDATER.set(this, State.Closed);
        cancelScheduledTasks();

        LedgerHandle lh = currentLedger;

        if (lh == null) {
            // No ledger to close, proceed with next step
            failPendingAddsThenFinishClose(() -> {
                invalidateAllReadHandles();
                closeAllCursors(result, null);
            });
            return;
        }

        log.debug().attr("ledgerId", lh.getId()).log("Closing current writing ledger");

        mbean.startDataLedgerCloseOp();
        try {
            lh.asyncClose((rc, lh1, ctx1) -> {
                log.debug().attr("ledgerId", lh.getId()).attr("rc", rc).log("Close complete for ledger");
                finishCloseAfterLedgerClose(result,
                        rc != BKException.Code.OK ? createManagedLedgerException(rc) : null);
            }, null);
        } catch (RejectedExecutionException e) {
            // The BookKeeper client is shut down. It failed the adds in flight on this thread, and the executor
            // rejected the handling of such a failure before BookKeeper called the callback of the close
            log.debug().attr("ledgerId", lh.getId()).exception(e).log("BookKeeper rejected the close of the ledger");
            finishCloseAfterLedgerClose(result, ManagedLedgerException.getManagedLedgerException(e));
        }
    }

    // A reader observing State.Closed also sees the close result published before it.
    CompletableFuture<Void> getCloseResult() {
        return closeResult;
    }

    private void finishCloseAfterLedgerClose(Futures.CloseFuture result, ManagedLedgerException ledgerCloseFailure) {
        mbean.endDataLedgerCloseOp();
        failPendingAddsThenFinishClose(() -> {
            // Release the read handles even if the current ledger failed to close, as nothing would release them later
            invalidateAllReadHandles();
            if (ledgerCloseFailure != null) {
                closeReadOnlyCursorLedgers();
                result.closeFailed(ledgerCloseFailure, null);
                return;
            }

            closeAllCursors(result, null);
        });
    }

    /**
     * After BookKeeper answers all adds to the closed ledger, wait for their completions on the ledger executor.
     * An add that filled its ledger has left the queue and may still be waiting for its rollover close callback.
     */
    private void failPendingAddsThenFinishClose(Runnable finishClose) {
        Runnable finishAfterAdds = () -> afterRolloverAdd(() -> {
            clearPendingAddEntries(new ManagedLedgerAlreadyClosedException("Managed ledger is closed"));
            finishClose.run();
        });
        try {
            executor.execute(finishAfterAdds);
        } catch (RejectedExecutionException e) {
            finishAfterAdds.run();
        }
    }

    private void afterRolloverAdd(Runnable task) {
        CompletableFuture<Void> rollover = addsClosingTheirLedger;
        if (rollover.isDone()) {
            task.run();
        } else {
            rollover.thenRun(task);
        }
    }

    /**
     * The add that filled its ledger calls this method on the managed ledger executor before it closes that ledger.
     * The add completes the returned future when it got its callback.
     */
    CompletableFuture<Void> trackAddThatClosesItsLedger() {
        CompletableFuture<Void> completion = new CompletableFuture<>();
        CompletableFuture<Void> previous = addsClosingTheirLedger;
        addsClosingTheirLedger = previous.isDone() ? completion : CompletableFuture.allOf(previous, completion);
        return completion;
    }

    static void notifyCloseResult(CompletableFuture<Void> result, CloseCallback callback, Object ctx) {
        result.whenComplete((ignore, e) -> {
            if (e != null) {
                callback.closeFailed(ManagedLedgerException.getManagedLedgerException(e), ctx);
            } else {
                callback.closeComplete(ctx);
            }
        });
    }

    private void closeReadOnlyCursorLedgers() {
        // These close paths skip graceful cursor close and only release local recovery handles.
        for (ManagedCursor cursor : cursors) {
            if (cursor instanceof ManagedCursorImpl managedCursor) {
                managedCursor.closeReadOnlyCursorLedger();
            }
        }
    }

    private void closeAllCursors(CloseCallback callback, final Object ctx) {
        // Close all cursors in parallel
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (ManagedCursor cursor : cursors) {
            Futures.CloseFuture closeFuture = new Futures.CloseFuture();
            cursor.asyncClose(closeFuture, null);
            futures.add(closeFuture);
        }

        FutureUtil.waitForAll(futures).whenComplete((__, error) -> {
            if (error == null) {
                callback.closeComplete(ctx);
            } else {
                callback.closeFailed(ManagedLedgerException.getManagedLedgerException(
                        FutureUtil.unwrapCompletionException(error)), ctx);
            }
        });
    }

    // //////////////////////////////////////////////////////////////////////
    // Callbacks

    @Override
    public synchronized void createComplete(int rc, final LedgerHandle lh, Object ctx) {
        createComplete(rc, lh, ctx, ledgerCreationGeneration);
    }

    private synchronized CreateCallback newLedgerCreationCallback() {
        long generation = ++ledgerCreationGeneration;
        return (rc, lh, ctx) -> createComplete(rc, lh, ctx, generation);
    }

    /**
     * Completes a ledger creation.
     *
     * @param generation the ledger creation that completed: if it is not the one in progress, because it was failed
     *                   by force and a new creation was started since, its ledger is discarded
     */
    @VisibleForTesting
    synchronized void createComplete(int rc, final LedgerHandle lh, Object ctx, long generation) {
        if (STATE_UPDATER.get(this) == State.Closed) {
            if (lh != null) {
                log.warn().attr("rc", rc)
                        .attr("ledgerId", lh != null ? lh.getId() : -1)
                        .log("Ledger create completed after the managed ledger is closed, deleting the ledger");
                // The ledger was not added to the ledgers list, so nothing else would delete it
                discardUnpublishedLedger(lh);
            }
            return;
        }

        log.debug().attr("rc", rc).attr("ledgerId", lh != null ? lh.getId() : -1).log("createComplete");

        if (checkAndCompleteLedgerOpTask(rc, lh, ctx)) {
            return;
        }

        if (generation != ledgerCreationGeneration) {
            discardStaleLedger(lh);
            return;
        }

        mbean.endDataLedgerCreateOp();
        if (STATE_UPDATER.get(this) == State.Terminated) {
            // Terminated while the ledger was being created, whether the creation succeeded, failed or timed out
            abortRolloverAfterTerminate(lh);
            return;
        }

        if (rc != BKException.Code.OK) {
            // The creation is over: if it was failed by force, its ledger may still be created later, and must not be
            // used then
            ledgerCreationGeneration++;
            if (state.isFenced()) {
                return;
            }

            log.error().attr("rc", rc).attr("message", BKException.getMessage(rc)).log("Error creating ledger");
            ManagedLedgerException status = createManagedLedgerException(rc);
            // no pending entries means that creating this new ledger is NOT caused by write failure
            if (pendingAddEntries.isEmpty()) {
                STATE_UPDATER.set(this, State.ClosedLedger);
            } else {
                STATE_UPDATER.set(this, State.WriteFailed);
            }

            // Empty the list of pending requests and make all of them fail
            clearPendingAddEntries(status);
            lastLedgerCreationFailureTimestamp = clock.millis();
        } else {
            log.info().attr("ledgerId", lh.getId()).log("Created new ledger");
            LedgerInfo newLedger = new LedgerInfo().setLedgerId(lh.getId()).setTimestamp(0);
            final AtomicBoolean callbackCompleted = new AtomicBoolean();
            final MetaStoreCallback<Void> cb = new MetaStoreCallback<Void>() {
                @Override
                public void operationComplete(Void v, Stat stat) {
                    if (!callbackCompleted.compareAndSet(false, true)) {
                        return;
                    }
                    log.debug().attr("version", stat).log("Updating of ledgers list after create complete");
                    ledgersStat = stat;
                    synchronized (ManagedLedgerImpl.this) {
                        try {
                            State state = STATE_UPDATER.get(ManagedLedgerImpl.this);
                            if (state == State.Closed || state.isFenced()) {
                                log.debug().log("skip ledger update after create complete ledger is closed or fenced");
                                lh.closeAsync().exceptionally(e -> {
                                    if (e != null) {
                                        log.error()
                                            .attr("ledgerId", lh.getId())
                                            .attr("error", e.getMessage())
                                            .log("Failed to close ledger");
                                    }
                                    return null;
                                });
                            } else if (state == State.Terminated) {
                                // Terminated while the ledgers list was being updated. The new ledger was not added
                                // to the in-memory list, so the metadata update of the terminate, which waits for
                                // this one to complete, drops it again
                                abortRolloverAfterTerminate(lh);
                            } else if (generation != ledgerCreationGeneration) {
                                // Failed by force while the ledgers list was being updated. As above, the next
                                // metadata update drops the new ledger again
                                discardStaleLedger(lh);
                            } else {
                                LedgerHandle originalCurrentLedger = currentLedger;
                                ledgers.put(lh.getId(), newLedger);
                                currentLedger = lh;
                                currentLedgerTimeoutTriggered = new AtomicBoolean();
                                currentLedgerEntries = 0;
                                currentLedgerSize = 0;
                                updateLedgersIdsComplete(originalCurrentLedger);
                                mbean.addLedgerSwitchLatencySample(System.currentTimeMillis()
                                        - lastLedgerCreationInitiationTimestamp, TimeUnit.MILLISECONDS);
                                // May need to update the cursor position
                                maybeUpdateCursorBeforeTrimmingConsumedLedger();
                            }
                        } finally {
                            metadataMutex.unlock();
                        }
                    }
                }

                @Override
                public void operationFailed(MetaStoreException e) {
                    if (!callbackCompleted.compareAndSet(false, true)) {
                        return;
                    }
                    log.warn().exceptionMessage(e).log("Error updating meta data with the new list of ledgers");
                    try {
                        handleBadVersion(e);
                    } catch (Throwable t) {
                        log.error().exception(t).log("Failed to fence the managed ledger");
                    } finally {
                        // Fence before allowing other metadata writers. Deletion also needs the mutex.
                        metadataMutex.unlock();
                    }
                    deleteLedgerAfterRolloverFailure(lh);
                    failRollover(generation, e);
                }
            };

            updateLedgersListAfterRollover(cb, lh, newLedger, generation);
        }
    }

    /**
     * Discards the ledger of a creation that was failed by force, because it did not complete in time, and that was
     * superseded by a new creation since.
     *
     * @param lh the ledger that was created, or null if the creation failed
     */
    private void discardStaleLedger(@Nullable LedgerHandle lh) {
        if (lh != null) {
            log.warn().attr("ledgerId", lh.getId())
                    .log("Ledger created after its creation was given up on, deleting it");
            FutureUtil.supplySafely(lh::closeAsync)
                    .whenComplete((ignore, ex) -> asyncDeleteLedger(lh.getId(), DEFAULT_LEDGER_DELETE_RETRIES));
        }
    }

    protected void handleBadVersion(Throwable e) {
        if (e instanceof BadVersionException) {
            setFenced();
        }
    }

    /**
     * Aborts a ledger rollover that was overtaken by the termination of the managed ledger. Nothing can be written
     * past the terminated position: the state is left untouched, the adds that were waiting for the new ledger are
     * failed, and the new ledger is discarded.
     *
     * @param lh the ledger that was just created, or null if there is no ledger to discard
     */
    private synchronized void abortRolloverAfterTerminate(@Nullable LedgerHandle lh) {
        log.info().attr("ledgerId", lh != null ? lh.getId() : -1)
                .log("Managed ledger was terminated during the ledger rollover, failing the pending adds");
        clearPendingAddEntries(new ManagedLedgerTerminatedException("Managed ledger was terminated"));
        if (lh != null) {
            // Close the write handle before deleting the ledger, so that the handle is not leaked
            lh.closeAsync().whenComplete((ignore, ex) -> asyncDeleteLedger(lh.getId(), DEFAULT_LEDGER_DELETE_RETRIES));
        }
    }

    private synchronized void failRollover(long generation, ManagedLedgerException error) {
        lastLedgerCreationFailureTimestamp = clock.millis();
        // Close and fencing handle pending adds on their own paths. Never fail adds belonging to a newer creation.
        if (generation != ledgerCreationGeneration || state == State.Closed || state.isFenced()) {
            return;
        }
        if (state == State.Terminated) {
            abortRolloverAfterTerminate(null);
        } else {
            STATE_UPDATER.set(this, State.ClosedLedger);
            clearPendingAddEntries(error);
        }
    }

    private void deleteLedgerAfterRolloverFailure(LedgerHandle lh) {
        mbean.startDataLedgerDeleteOp();
        // Preserve the single deletion attempt, including when submission fails synchronously.
        FutureUtil.supplySafely(() -> asyncDeleteLedger(lh.getId(), 1)).whenComplete((ignored, error) -> {
            mbean.endDataLedgerDeleteOp();
            if (error != null) {
                log.warn().attr("ledgerId", lh.getId()).exception(error).log("Failed to delete rollover ledger");
            }
        });
    }

    private void discardUnpublishedLedger(LedgerHandle lh) {
        FutureUtil.supplySafely(lh::closeAsync).whenComplete((ignored, error) -> {
            if (error != null) {
                log.warn().attr("ledgerId", lh.getId()).exception(error).log("Failed to close rollover ledger");
            }
            deleteLedgerAfterRolloverFailure(lh);
        });
    }

    private synchronized void updateLedgersListAfterRollover(MetaStoreCallback<Void> callback, LedgerHandle lh,
                                                             LedgerInfo newLedger, long generation) {
        State currentState = STATE_UPDATER.get(this);
        if (currentState == State.Closed || currentState.isFenced()) {
            discardUnpublishedLedger(lh);
            return;
        }
        if (currentState == State.Terminated) {
            // Terminated while this update was deferred: the new ledger must not make it to the ledgers list
            abortRolloverAfterTerminate(lh);
            return;
        }
        if (generation != ledgerCreationGeneration) {
            // Failed by force while this update was deferred
            discardStaleLedger(lh);
            return;
        }

        if (!metadataMutex.tryLock()) {
            // Defer update for later
            try {
                scheduledExecutor.schedule(() -> updateLedgersListAfterRollover(callback, lh, newLedger, generation),
                        100, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                // No mutex was acquired, so the metadata callback must not run.
                log.warn().attr("ledgerId", lh.getId()).exception(e).log("Failed to defer rollover");
                discardUnpublishedLedger(lh);
                failRollover(generation, ManagedLedgerException.getManagedLedgerException(e));
            }
            return;
        }

        try {
            log.debug().attr("version", ledgersStat).log("Updating ledgers ids with new ledger");
            ManagedLedgerInfo mlInfo = getManagedLedgerInfo(newLedger);
            store.asyncUpdateLedgerIds(name, mlInfo, ledgersStat, callback);
        } catch (Throwable t) {
            log.warn().attr("ledgerId", lh.getId()).exception(t)
                    .log("Failed to initiate ledgers list update after rollover");
            callback.operationFailed(t instanceof MetaStoreException e ? e : new MetaStoreException(t));
        }
    }

    @VisibleForTesting
    void createNewOpAddEntryForNewLedger() {
        // Avoid use same OpAddEntry between different ledger handle
        int pendingSize = pendingAddEntries.size();
        OpAddEntry existsOp;
        do {
            existsOp = pendingAddEntries.poll();
            if (existsOp != null) {
                // If op is used by another ledger handle, we need to close it and create a new one
                if (existsOp.ledger != null) {
                    existsOp = existsOp.duplicateAndClose(currentLedgerTimeoutTriggered);
                } else {
                    // It may happen when the following operations execute at the same time, so it is expected.
                    // - Adding entry.
                    // - Switching ledger.
                    existsOp.setTimeoutTriggered(currentLedgerTimeoutTriggered);
                }
                existsOp.setLedger(currentLedger);
                pendingAddEntries.add(existsOp);
            }
        } while (existsOp != null && --pendingSize > 0);
    }

    protected synchronized void updateLedgersIdsComplete(@Nullable LedgerHandle originalCurrentLedger) {
        STATE_UPDATER.set(this, State.LedgerOpened);
        long opened = System.nanoTime();
        // Delete original "currentLedger" if it has been removed from "ledgers".
        if (originalCurrentLedger != null && !ledgers.containsKey(originalCurrentLedger.getId())){
            pendingEmptyLedger = null;
            asyncDeleteLedgerWithConcurrencyLimit(originalCurrentLedger.getId(), (rc, ctx) -> {
                mbean.endDataLedgerDeleteOp();
                log.info().attr("ledgerId", originalCurrentLedger.getId())
                        .attr("rc", rc).log("Delete complete for empty ledger");
            }, null);
        }
        updateLastLedgerCreatedTimeAndScheduleRolloverTask();

        log.debug().attr("count", pendingAddEntries.size()).log("Resending pending messages");

        createNewOpAddEntryForNewLedger();

        // Process all the pending addEntry requests
        for (OpAddEntry op : pendingAddEntries) {
            ++currentLedgerEntries;
            currentLedgerSize += op.data.readableBytes();

            log.debug().attr("op", op).log("Sending");

            if (currentLedgerIsFull()) {
                STATE_UPDATER.set(this, State.ClosingLedger);
                op.setCloseWhenDone(true);
                op.initiateAfterOpen(opened);
                if (STATE_UPDATER.get(this) == State.LedgerOpened) {
                    // The add failed before it was written and left the ledger open: go on with the next add
                    continue;
                }
                log.debug().attr("ledgerId", currentLedger.getId())
                        .attr("queueSize", pendingAddEntries.size())
                        .log("Stop writing into ledger");
                break;
            } else {
                op.initiateAfterOpen(opened);
            }
        }
    }

    synchronized void addEntryFailedDueToConcurrentlyModified(final LedgerHandle currentLedger, int errorCode) {
        boolean fencedAfterSessionLoss = errorCode == BKException.Code.LedgerFencedException
                && factory.isMetadataSessionLost();
        // The method "addEntryFailedDueToConcurrentlyModified" will be triggered for a certain ledger at most once.
        if (ledgerRecheckInProgress.getLeft() == currentLedger.getId()) {
            // A recheck that started while the metadata session was alive waits for the metadata service; a fencing
            // after the session was lost replaces it
            if (fencedAfterSessionLoss && !ledgerRecheckInProgress.getRight().isDone()) {
                fenceByAnotherWriter(currentLedger, errorCode);
            }
            return;
        }
        if (fencedAfterSessionLoss) {
            fenceByAnotherWriter(currentLedger, errorCode);
            return;
        }
        CompletableFuture<Integer> recheck = new CompletableFuture<>();
        ledgerRecheckInProgress = new ImmutablePair<>(currentLedger.getId(), recheck);
        ledgerRecheckHandle = currentLedger;
        ledgerRecheckErrorCode = errorCode;
        OpenCallback opencb = (rc, lh, ctx) -> {
            synchronized (ManagedLedgerImpl.this) {
                recheckCompleted(currentLedger, recheck, rc, lh, errorCode);
            }
        };
        bookKeeper.newOpenLedgerOp()
                .withRecovery(true)
                .withLedgerId(currentLedger.getId())
                .withDigestType(config.getDigestType())
                .withPassword(config.getPassword())
                .withKeepUpdateMetadata(true)
                .withLoggerContext(log)
                .withOrderingKey(name)
                .execute()
                .whenComplete((rh, ex) -> completeOpenCallback(log, currentLedger.getId(), opencb, rh, ex));
    }

    /**
     * Another client fenced the current ledger after this broker lost its metadata session: usually a broker that
     * took the topic over, once the metadata store expired this broker's session and its locks. Without the metadata
     * service, this broker can neither read the ledger's metadata to check it nor create a new ledger, so the pending
     * adds would wait until the metadata service returns. Fence the managed ledger instead: the pending adds fail now,
     * the topic closes, and the clients look the topic up again.
     */
    private synchronized void fenceByAnotherWriter(LedgerHandle currentLedger, int errorCode) {
        ledgerRecheckInProgress = new ImmutablePair<>(currentLedger.getId(),
                CompletableFuture.completedFuture(errorCode));
        ledgerRecheckHandle = null;
        State state = STATE_UPDATER.get(this);
        if (state == State.Closed || state == State.Terminated || state == State.FencedForDeletion) {
            // Closed, terminated or being deleted meanwhile: keep that state and fail the pending adds as for it
            ledgerClosed(currentLedger);
        } else {
            log.warn().attr("ledgerId", currentLedger.getId())
                    .attr("lastAddConfirmed", currentLedger.getLastAddConfirmed())
                    .attr("rc", errorCode)
                    .log("Fencing the managed ledger: another client fenced the current ledger after the metadata"
                            + " session was lost");
            setFenced(new ManagedLedgerFencedByAnotherWriterException("ManagedLedger " + name + " is fenced: another"
                    + " client fenced its current ledger " + currentLedger.getId() + " after the metadata session"
                    + " was lost"));
        }
        closeConcurrentlyModifiedLedger(currentLedger);
    }

    /**
     * The metadata session was lost: a recheck of a fenced ledger that is still waiting for the metadata service
     * fences the managed ledger at once, since no other add may fail to tell it.
     */
    synchronized void metadataSessionLost() {
        LedgerHandle recheckHandle = ledgerRecheckHandle;
        // the session may have been reestablished since the factory scheduled this
        if (factory.isMetadataSessionLost() && recheckHandle != null
                && ledgerRecheckErrorCode == BKException.Code.LedgerFencedException
                && ledgerRecheckInProgress.getLeft() == recheckHandle.getId()
                && !ledgerRecheckInProgress.getRight().isDone()) {
            fenceByAnotherWriter(recheckHandle, ledgerRecheckErrorCode);
        }
    }

    /** Whether a recheck of the current ledger is waiting for its open with recovery. */
    @VisibleForTesting
    synchronized boolean isLedgerRecheckPending() {
        return ledgerRecheckHandle != null && !ledgerRecheckInProgress.getRight().isDone();
    }

    private void recheckCompleted(LedgerHandle currentLedger, CompletableFuture<Integer> recheck, int rc,
                                  LedgerHandle lh, int errorCode) {
        recheck.complete(rc);
        if (lh != null) {
            // A read handle, opened only to recover the ledger and read its last add confirmed
            closeRecheckHandle(lh);
        }
        if (ledgerRecheckInProgress.getRight() != recheck) {
            // The managed ledger was fenced meanwhile, after the metadata session was lost
            log.debug().attr("ledgerId", currentLedger.getId()).attr("rc", rc)
                    .log("Ignoring the recheck of a ledger that another client fenced after the metadata session"
                            + " was lost");
            return;
        }
        ledgerRecheckHandle = null;
        if (rc == Code.OK) {
            log.info().attr("ledgerId", lh.getId())
                    .attr("inMemoryLac", currentLedger.getLastAddConfirmed())
                    .attr("storedLac", lh.getLastAddConfirmed())
                    .log("Successfully opened ledger to check the last add confirmed"
                            + " position when the ledger was concurrently modified"
                            + " (the ledger may be closed by auto-replication)");
            ledgerClosed(currentLedger, lh.getLastAddConfirmed());
            closeConcurrentlyModifiedLedger(currentLedger);
        } else {
            log.error().attr("ledgerId", currentLedger.getId())
                .attr("lastAddConfirmed", currentLedger.getLastAddConfirmed())
                .attr("rc", rc)
                .log("Fencing the topic to ensure durability and consistency"
                        + " (the current ledger was concurrently modified"
                        + " by another bookie client, which is not expected)");
            // Stop switching ledger and write topic metadata, to avoid messages lost. The doc of
            // LedgerHandle also mentioned this: https://github.com/apache/bookkeeper/blob/release-4.17.2/
            // bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2047-L2048.
            handleBadVersion(new BadVersionException("the current ledger " + currentLedger.getId()
                + " was concurrent modified by a other bookie client. The error code is: " + errorCode));
        }
    }

    private void closeRecheckHandle(LedgerHandle lh) {
        lh.closeAsync().whenComplete((ignore, e) -> {
            if (e != null) {
                log.debug().attr("ledgerId", lh.getId()).exceptionMessage(e)
                        .log("Error when closing the handle of a ledger's recheck");
            }
        });
    }

    /** Closes the abandoned write handle, or it leaks with its periodic explicit-LAC flush task. */
    private void closeConcurrentlyModifiedLedger(LedgerHandle currentLedger) {
        currentLedger.asyncClose((closeRc, closedLedger, closeCtx) -> {
            if (closeRc != Code.OK) {
                log.debug().attr("ledgerId", currentLedger.getId())
                        .attr("status", BKException.getMessage(closeRc))
                        .log("Error when closing ledger after it was concurrently modified");
            }
        }, null);
    }

    synchronized void ledgerClosed(final LedgerHandle lh) {
        ledgerClosed(lh, null);
    }

    // //////////////////////////////////////////////////////////////////////
    // Private helpers

    synchronized void ledgerClosed(final LedgerHandle lh, Long lastAddConfirmed) {
        final State state = STATE_UPDATER.get(this);
        LedgerHandle currentLedger = this.currentLedger;
        if (currentLedger == lh && (state == State.ClosingLedger || state == State.LedgerOpened)) {
            STATE_UPDATER.set(this, State.ClosedLedger);
        } else if (state == State.Closed) {
            // The managed ledger close drains pending adds after the rollover callback.
            return;
        } else if (state.isFenced()) {
            afterRolloverAdd(() -> clearPendingAddEntries(
                    new ManagedLedgerFencedException("Managed ledger is fenced")));
            return;
        } else if (state == State.Terminated) {
            // The managed ledger was terminated during the write operation: the ledger got closed under the in-flight
            // adds, and no new ledger will be created to retry them
            afterRolloverAdd(() -> clearPendingAddEntries(
                    new ManagedLedgerTerminatedException("Managed ledger was terminated")));
            return;
        } else {
            // In case we get multiple write errors for different outstanding write request, we should close the ledger
            // just once
            return;
        }

        updateClosedLedgerInfo(lh, lastAddConfirmed, true);

        trimConsumedLedgersInBackground();

        maybeOffloadInBackground(AUTOMATIC_OFFLOAD_TRIGGER);

        createLedgerAfterClosed();
    }

    private void updateClosedLedgerInfo(final LedgerHandle lh, Long lastAddConfirmed, boolean removeEmptyLedger) {
        long entriesInLedger = lastAddConfirmed != null ? lastAddConfirmed + 1 : lh.getLastAddConfirmed() + 1;
        log.debug().attr("ledgerId", lh.getId()).attr("entries", entriesInLedger).log("Ledger has been closed");
        if (entriesInLedger > 0) {
            // Recovery during termination may have found entries that the write handle did not confirm.
            restorePendingEmptyLedger();
            ledgers.compute(lh.getId(), (ledgerId, oldInfo) -> {
                LedgerInfo info = new LedgerInfo();
                if (oldInfo != null) {
                    info.copyFrom(oldInfo);
                } else {
                    info.setLedgerId(ledgerId);
                }
                return info.setEntries(entriesInLedger).setSize(lh.getLength()).setTimestamp(clock.millis());
            });
        } else if (removeEmptyLedger) {
            pendingEmptyLedger = ledgers.remove(lh.getId());
            mbean.startDataLedgerDeleteOp();
        }
    }

    private synchronized void restorePendingEmptyLedger() {
        if (pendingEmptyLedger != null) {
            ledgers.put(pendingEmptyLedger.getLedgerId(), pendingEmptyLedger);
            pendingEmptyLedger = null;
            mbean.endDataLedgerDeleteOp();
        }
    }

    @Override
    public void skipNonRecoverableLedger(long ledgerId){
        for (ManagedCursor managedCursor : cursors) {
            managedCursor.skipNonRecoverableLedger(ledgerId);
        }
        if (config.getNonRecoverableDataMetricsCallback() != null) {
            config.getNonRecoverableDataMetricsCallback().onSkipNonRecoverableLedger(ledgerId);
        }
    }

    synchronized void createLedgerAfterClosed() {
        if (isNeededCreateNewLedgerAfterCloseLedger()) {
            log.info().attr("previousLedgerId", currentLedger == null ? "null" : currentLedger.getId())
                    .log("Creating a new ledger after closed");
            STATE_UPDATER.set(this, State.CreatingLedger);
            this.lastLedgerCreationInitiationTimestamp = System.currentTimeMillis();
            mbean.startDataLedgerCreateOp();
            CreateCallback createCallback = newLedgerCreationCallback();
            // Use the executor here is to avoid use the Zookeeper thread to create the ledger which will lead
            // to deadlock at the zookeeper client, details to see https://github.com/apache/pulsar/issues/13736
            this.executor.execute(() ->
                    asyncCreateLedger(bookKeeper, config, digestType, createCallback, Collections.emptyMap(), log));
        }
    }

    boolean isNeededCreateNewLedgerAfterCloseLedger() {
        final State state = STATE_UPDATER.get(this);
        if (state != State.CreatingLedger && state != State.LedgerOpened) {
            return true;
        }
        return false;
    }

    @VisibleForTesting
    @SuppressWarnings("deprecation")
    @Override
    public void rollCurrentLedgerIfFull() {
        log.info("Start checking if current ledger is full");
        if (currentLedgerEntries > 0 && currentLedgerIsFull()
                && STATE_UPDATER.compareAndSet(this, State.LedgerOpened, State.ClosingLedger)) {
            currentLedger.asyncClose(new AsyncCallback.CloseCallback() {
                @Override
                public void closeComplete(int rc, LedgerHandle lh, Object o) {
                    checkArgument(currentLedger.getId() == lh.getId(), "ledgerId %s doesn't match with "
                                  + "acked ledgerId %s", currentLedger.getId(), lh.getId());

                    if (rc == BKException.Code.OK) {
                        log.debug().attr("ledgerId", lh.getId())
                                .log("Successfully closed ledger, trigger by rollover full ledger");
                    } else {
                        log.warn().attr("ledgerId", lh.getId())
                                .attr("status", BKException.getMessage(rc))
                                .log("Error when closing ledger, trigger by rollover full ledger");
                    }

                    ledgerClosed(lh);
                }
            }, null);
        }
    }

    @Override
    public CompletableFuture<Position> asyncFindPosition(Predicate<Entry> predicate) {
        Map.Entry<Long, LedgerInfo> firstLedger = ledgers.firstEntry();
        if (firstLedger == null) {
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<Position> future = new CompletableFuture<>();
        final Position startPosition = PositionFactory.create(firstLedger.getKey(), 0);
        AsyncCallbacks.FindEntryCallback findEntryCallback = new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                final Position finalPosition;
                if (position == null) {
                    finalPosition = startPosition;
                    log.info().attr("predicate", predicate)
                            .attr("position", startPosition)
                            .log("Unable to find position for predicate. Use the first position instead.");
                } else {
                    finalPosition = getNextValidPosition(position);
                }
                future.complete(finalPosition);
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                                        Object ctx) {
                // Propagate the storage failure: completing with null would make callers
                // report a read error as "not found" (or fail with a NullPointerException).
                log.warn().attr("predicate", predicate)
                        .attr("failedReadPosition", failedReadPosition.orElse(null))
                        .exception(exception)
                        .log("Unable to find position for predicate");
                future.completeExceptionally(exception);
            }
        };
        long max = getNumberOfEntries() - 1;
        OpFindNewest op = new OpFindNewest(this, startPosition, predicate, max, findEntryCallback, null);
        op.find();
        return future;
    }

    @Override
    public ManagedLedgerInterceptor getManagedLedgerInterceptor() {
        return managedLedgerInterceptor;
    }

    synchronized void clearPendingAddEntries(ManagedLedgerException e) {
        OpAddEntry op;
        while ((op = pendingAddEntries.poll()) != null) {
            try {
                op.failed(e);
            } catch (Throwable t) {
                // The adds behind this one still need their callback
                log.warn().exception(t).log("The callback of a failed add threw an exception");
            }
        }
    }

    /**
     * Fails the adds that arrived after the managed ledger was terminated, once the adds that were in flight ahead of
     * them have completed (see {@link #internalAsyncAddEntry}). Those are the adds at the head of the queue that were
     * never initiated. Runs on the managed ledger executor, after an add completed. A managed ledger fenced since then
     * fails them as fenced instead; closing it fails them along with the other pending adds.
     */
    void failAddsQueuedAfterTermination() {
        State state = STATE_UPDATER.get(this);
        if (state != State.Terminated && !state.isFenced()) {
            return;
        }
        synchronized (this) {
            OpAddEntry op;
            while ((op = pendingAddEntries.peek()) != null && op.state == OpAddEntry.State.OPEN) {
                pendingAddEntries.poll();
                op.failed(state == State.Terminated
                        ? new ManagedLedgerTerminatedException("Managed ledger was already terminated")
                        : new ManagedLedgerFencedException());
            }
        }
    }

    /**
     * Reads the entries of the passed operation. Never fails synchronously: the cursor has already counted the
     * operation as a pending read and relies on a completion callback to undo that, so a failure to submit the
     * read - including an error such as {@link OutOfMemoryError} thrown while building or dispatching it, before
     * anything was submitted to the bookkeeper - is reported through {@code readEntriesFailed}.
     */
    void asyncReadEntries(OpReadEntry opReadEntry) {
        try {
            opReadEntry.notifyReadStarted();
            asyncReadEntriesInternal(opReadEntry);
        } catch (Throwable t) {
            log.error().attr("readPosition", opReadEntry.readPosition).exception(t).log("Failed to submit read");
            opReadEntry.readEntriesFailed(ManagedLedgerException.getManagedLedgerException(t), opReadEntry.ctx);
        }
    }

    private void asyncReadEntriesInternal(OpReadEntry opReadEntry) {
        final State state = STATE_UPDATER.get(this);
        if (state.isFenced() || state == State.Closed) {
            opReadEntry.readEntriesFailed(new ManagedLedgerFencedException(), opReadEntry.ctx);
            return;
        }
        if (opReadEntry.readPosition.compareTo(opReadEntry.maxPosition) > 0) {
            // A bounded read can run past its limit while advancing to the next ledger.
            opReadEntry.updateReadPosition(opReadEntry.readPosition);
            opReadEntry.checkReadCompletion();
            return;
        }

        long ledgerId = opReadEntry.readPosition.getLedgerId();

        LedgerHandle currentLedger = this.currentLedger;

        if (isReadFromCurrentLedger(currentLedger, ledgerId)) {
            // Current writing ledger is not in the cache (since we don't want
            // it to be automatically evicted), and we cannot use 2 different
            // ledger handles (read & write)for the same ledger.
            internalReadFromLedger(currentLedger, opReadEntry);
        } else {
            LedgerInfo ledgerInfo = ledgers.get(ledgerId);
            if (ledgerInfo == null || ledgerInfo.getEntries() == 0) {
                // Cursor is pointing to an empty ledger, there's no need to try opening it. Skip this ledger and
                // move to the next one
                opReadEntry.updateReadPosition(PositionFactory.create(opReadEntry.readPosition.getLedgerId() + 1, 0));
                opReadEntry.checkReadCompletion();
                return;
            }

            // Optimization: Check if all entries in this ledger have been deleted (acknowledged)
            // If so, skip opening the ledger and move to the next one
            if (opReadEntry.cursor != null && opReadEntry.skipOpenLedgerFullyAcked
                && isLedgerFullyAcked(ledgerId, ledgerInfo, opReadEntry.cursor)) {
                log.info().attr("ledgerId", ledgerId)
                        .log("All entries in ledger have been acked, skipping ledger opening");
                // Move to the next ledger
                Long nextLedgerId = ledgers.ceilingKey(ledgerId + 1);
                opReadEntry.updateReadPosition(
                    PositionFactory.create(Objects.requireNonNullElseGet(nextLedgerId, () -> ledgerId + 1), 0));
                opReadEntry.checkReadCompletion();
                return;
            }

            // Get a ledger handle to read from
            getLedgerHandle(ledgerId).thenAccept(ledger -> internalReadFromLedger(ledger, opReadEntry)).exceptionally(ex
                    -> {
                log.error().attr("position", opReadEntry.readPosition).exceptionMessage(ex)
                        .log("Error opening ledger for reading");
                opReadEntry.readEntriesFailed(ManagedLedgerException.getManagedLedgerException(ex.getCause()),
                        opReadEntry.ctx);
                return null;
            });
        }
    }

    /**
     * Check if all entries in the specified ledger have been acknowledged by the cursor.
     * This optimization helps avoid opening ledgers that have no unacked entries.
     *
     * @param ledgerId the ledger ID to check
     * @param ledgerInfo the ledger information
     * @param cursor the cursor reading from this ledger
     * @return true if all entries in the ledger have been acknowledged, false otherwise
     */
    private boolean isLedgerFullyAcked(long ledgerId, LedgerInfo ledgerInfo, ManagedCursorImpl cursor) {
        if (ledgerInfo == null || ledgerInfo.getEntries() == 0) {
            return true;
        }

        // Get the cursor's mark delete position
        Position markDeletedPosition = cursor.getMarkDeletedPosition();
        if (markDeletedPosition == null) {
            return false;
        }

        // If the mark delete position is in a later ledger, then this ledger is fully acknowledged
        if (markDeletedPosition.getLedgerId() > ledgerId) {
            return true;
        }

        // Check if all entries in this ledger are individually deleted
        if (markDeletedPosition.getLedgerId() <= ledgerId) {
            final long lastEntryInLedger = ledgerInfo.getEntries() - 1;
            Position startPosition = PositionFactory.create(ledgerId, 0);
            if (markDeletedPosition.getLedgerId() == ledgerId) {
                // The mark delete position represents the last acknowledged entry
                // If it points to the last entry in the ledger, then the ledger is fully acknowledged
                if (markDeletedPosition.getEntryId() >= lastEntryInLedger) {
                    return true;
                }

                startPosition = markDeletedPosition;
            }

            Range<Position> scanRange =
                Range.closed(startPosition, PositionFactory.create(ledgerId, lastEntryInLedger));
            long unackMessages = cursor.getNumberOfEntries(scanRange);
            // All entries are individually deleted
            return unackMessages == 0;
        }

        // If mark delete position is in an earlier ledger, this ledger is not consumed
        return false;
    }

    public CompletableFuture<LedgerMetadata> getLedgerMetadata(long ledgerId) {
        LedgerHandle currentLedger = this.currentLedger;
        if (currentLedger != null && ledgerId == currentLedger.getId()) {
            return CompletableFuture.completedFuture(currentLedger.getLedgerMetadata());
        } else {
            return getLedgerHandle(ledgerId).thenApply(rh -> rh.getLedgerMetadata());
        }
    }

    @Override
    public CompletableFuture<LedgerInfo> getLedgerInfo(long ledgerId) {
        CompletableFuture<LedgerInfo> result = new CompletableFuture<>();
        final LedgerInfo ledgerInfo = ledgers.get(ledgerId);
        result.complete(ledgerInfo);
        return result;
    }

    @Override
    public Optional<LedgerInfo> getOptionalLedgerInfo(long ledgerId) {
        return Optional.ofNullable(ledgers.get(ledgerId));
    }

    public CompletableFuture<ReadHandle> reopenReadHandle(long ledgerId) {
        invalidateReadHandle(ledgerId);
        return getLedgerHandle(ledgerId);
    }

    /**
     * Whether the entries of the given ledger are read through the handle of the current ledger. The final ledger of a
     * terminated managed ledger stays the current ledger but can be offloaded, after which its BookKeeper copy gets
     * deleted: it is then read through {@link #getLedgerHandle(long)}, like any other offloaded ledger.
     */
    private boolean isReadFromCurrentLedger(LedgerHandle currentLedger, long ledgerId) {
        if (currentLedger == null || ledgerId != currentLedger.getId()) {
            return false;
        }
        LedgerInfo info = ledgers.get(ledgerId);
        return info == null || !info.hasOffloadContext() || !info.getOffloadContext().isComplete();
    }

    /**
     * The size of an entry of the given ledger that the inflight reads limiter acquires a read's permits with: the
     * ledger's length per entry, as its read handle has them, with {@link
     * RangeEntryCacheImpl#BOOKKEEPER_READ_OVERHEAD_PER_ENTRY}. It's negative when the ledger has no entries or isn't
     * known, for which the entry caches' estimates differ.
     */
    long getEstimatedReadEntrySize(long ledgerId) {
        LedgerHandle currentLedger = this.currentLedger;
        long length;
        long entries;
        if (isReadFromCurrentLedger(currentLedger, ledgerId)) {
            length = currentLedger.getLength();
            entries = currentLedger.getLastAddConfirmed() + 1;
        } else {
            LedgerInfo info = ledgers.get(ledgerId);
            if (info == null) {
                return -1;
            }
            length = info.getSize();
            entries = info.getEntries();
        }
        if (length <= 0 || entries <= 0) {
            return -1;
        }
        return Math.max(1, length / entries) + RangeEntryCacheImpl.BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
    }

    CompletableFuture<ReadHandle> getLedgerHandle(long ledgerId) {
        if (readHandlesReleased) {
            return FutureUtil.failedFuture(
                    new ManagedLedgerAlreadyClosedException("Managed ledger was already closed"));
        }
        CompletableFuture<ReadHandle> ledgerHandle = ledgerCache.get(ledgerId);
        if (ledgerHandle != null) {
            return ledgerHandle;
        }

        return openLedgerHandleOnCacheMiss(ledgerId);
    }

    @VisibleForTesting
    CompletableFuture<ReadHandle> openLedgerHandleOnCacheMiss(long ledgerId) {
        // If not present try again and create if necessary
        return ledgerCache.computeIfAbsent(ledgerId, lid -> {
            // Open the ledger for reading if it was not already opened
            log.debug().attr("ledgerId", ledgerId).log("Asynchronously opening ledger for read");
            mbean.startDataLedgerOpenOp();

            CompletableFuture<ReadHandle> promise = new CompletableFuture<>();

            LedgerInfo info = ledgers.get(ledgerId);
            CompletableFuture<ReadHandle> openFuture;

            if (config.getLedgerOffloader() != null
                    && config.getLedgerOffloader().getOffloadPolicies() != null
                    && config.getLedgerOffloader().getOffloadPolicies()
                    .getManagedLedgerOffloadedReadPriority() == OffloadedReadPriority.BOOKKEEPER_FIRST
                    && info != null && info.hasOffloadContext()
                    && !info.getOffloadContext().isBookkeeperDeleted()) {
                openFuture = bookKeeper.newOpenLedgerOp()
                        .withRecovery(!isReadOnly())
                        .withLedgerId(ledgerId)
                        .withDigestType(config.getDigestType())
                        .withPassword(config.getPassword())
                        .withLoggerContext(log)
                        .withOrderingKey(name)
                        .execute();

            } else if (info != null && info.hasOffloadContext() && info.getOffloadContext().isComplete()) {

                UUID uid = new UUID(info.getOffloadContext().getUidMsb(), info.getOffloadContext().getUidLsb());
                // TODO: improve this to load ledger offloader by driver name recorded in metadata
                Map<String, String> offloadDriverMetadata = OffloadUtils.getOffloadDriverMetadata(info);
                offloadDriverMetadata.put("ManagedLedgerName", name);
                log.info().attr("ledgerId", ledgerId)
                        .attr("driver", config.getLedgerOffloader().getOffloadDriverName())
                        .attr("uid", uid).log("Opening ledger from offload driver");
                openFuture = config.getLedgerOffloader().readOffloaded(ledgerId, uid,
                        offloadDriverMetadata);
            } else {
                openFuture = bookKeeper.newOpenLedgerOp()
                        .withRecovery(!isReadOnly())
                        .withLedgerId(ledgerId)
                        .withDigestType(config.getDigestType())
                        .withPassword(config.getPassword())
                        .withLoggerContext(log)
                        .withOrderingKey(name)
                        .execute();
            }
            openFuture.whenCompleteAsync((res, ex) -> {
                mbean.endDataLedgerOpenOp();
                if (ex != null) {
                    ledgerCache.remove(ledgerId, promise);
                    promise.completeExceptionally(createManagedLedgerException(ex));
                } else if (readHandlesReleased && ledgerCache.remove(ledgerId, promise)) {
                    // This managed ledger was closed after this open started and its cached handles were released, so
                    // nothing would release this one. A handle cached before that is released by the close.
                    res.closeAsync().exceptionally(closeEx -> {
                        log.warn().attr("ledgerId", ledgerId).exception(closeEx)
                                .log("Failed to close a Ledger ReadHandle opened while closing");
                        return null;
                    });
                    promise.completeExceptionally(
                            new ManagedLedgerAlreadyClosedException("Managed ledger was already closed"));
                } else {
                    log.debug().attr("ledgerId", ledgerId).log("Successfully opened ledger for reading");
                    promise.complete(res);
                }
            }, executor);
            return promise;
        });
    }

    /**
     * Returns whether the entries of the given ledger are currently read from tiered storage, i.e. whether its opened
     * read handle is an {@link OffloadedLedgerHandle}. Returns false if no read handle is opened for the ledger.
     */
    public boolean isReadFromOffloadedLedgerHandle(long ledgerId) {
        CompletableFuture<ReadHandle> handleFuture = ledgerCache.get(ledgerId);
        return handleFuture != null && handleFuture.isDone() && !handleFuture.isCompletedExceptionally()
                && handleFuture.getNow(null) instanceof OffloadedLedgerHandle;
    }

    /**
     * Returns the entry ids around {@code position}, in its ledger, that the read handle of an offloaded ledger can
     * read without scanning previous entries, see {@link OffloadedLedgerHandle#getIndexedEntryIdFloor(long)}: the
     * greatest one lower than or equal to the entry id of {@code position}, and the lowest one greater than or equal
     * to it, each one -1 when there is none. Completes with null if the ledger is not offloaded, or not read through
     * an {@link OffloadedLedgerHandle}.
     *
     * <p>The read handle of an offloaded ledger is opened if needed, as reading an entry of the ledger would do, so
     * that the result does not depend on which ledgers were read before. Completes exceptionally if opening it fails.
     */
    CompletableFuture<long[]> getIndexedEntryIdsAround(Position position) {
        long ledgerId = position.getLedgerId();
        LedgerInfo info = ledgers.get(ledgerId);
        if (info == null || !info.hasOffloadContext() || !info.getOffloadContext().isComplete()) {
            return CompletableFuture.completedFuture(null);
        }
        return getLedgerHandle(ledgerId).thenApply(handle -> {
            if (!(handle instanceof OffloadedLedgerHandle offloadedLedgerHandle)) {
                return null;
            }
            return new long[] {offloadedLedgerHandle.getIndexedEntryIdFloor(position.getEntryId()),
                    offloadedLedgerHandle.getIndexedEntryIdCeiling(position.getEntryId())};
        });
    }

    // Temporary read handles have no cache owner to close them when the managed ledger is unloaded.
    static CompletableFuture<Void> closeReadHandleAsync(ReadHandle handle, Logger log) {
        return FutureUtil.supplySafely(handle::closeAsync).exceptionally(error -> {
            log.debug().attr("ledgerId", handle.getId()).exception(error).log("Failed to close temporary read handle");
            return null;
        });
    }

    void invalidateReadHandle(long ledgerId) {
        CompletableFuture<ReadHandle> rhf = ledgerCache.remove(ledgerId);
        if (rhf != null) {
            rhf.thenCompose(r -> {
                if (r instanceof OffloadedLedgerHandle) {
                    log.info().attr("ledgerId", ledgerId)
                            .attr("driver", config.getLedgerOffloader().getOffloadDriverName())
                            .log("Closing ledger from offload driver");
                }
                return r.closeAsync().exceptionally(ex -> {
                    log.warn().attr("ledgerId", ledgerId)
                            .attr("type", r.getClass().getName()).exception(ex)
                            .log("Failed to close ledger ReadHandle");
                    return null;
                });
            }).exceptionally(ex -> {
                log.warn().attr("ledgerId", ledgerId).exception(ex).log("Failed to close Ledger ReadHandle");
                return null;
            });
        }
    }

    private void invalidateAllReadHandles() {
        // Set before releasing them, so that a handle cached after this is released by its open instead
        readHandlesReleased = true;
        ledgerCache.forEach((ledgerId, readHandle) -> invalidateReadHandle(ledgerId));
    }

    /**
     * Releases a handle that a read failed on, like {@link #invalidateLedgerHandle(ReadHandle)}, and opens the ledger
     * again with its current metadata, which the reads that failed on the same handle share.
     *
     * @return the handle opened again when its ensembles differ from the failed one's, e.g. after the ledger was
     *         re-replicated off a decommissioned bookie, so that the read can be retried on the new bookies; null when
     *         a retry would read from the same bookies, the handle reads offloaded data, which re-replication doesn't
     *         move, the ledger no longer belongs to the managed ledger, or it can't be opened again
     */
    public CompletableFuture<ReadHandle> reopenLedgerHandleIfReplicated(ReadHandle ledgerHandle) {
        invalidateLedgerHandle(ledgerHandle);
        long ledgerId = ledgerHandle.getId();
        LedgerHandle currentLedger = this.currentLedger;
        if (ledgerHandle == currentLedger || ledgerHandle instanceof OffloadedLedgerHandle
                || !ledgers.containsKey(ledgerId)) {
            return CompletableFuture.completedFuture(null);
        }
        return getLedgerHandle(ledgerId).handle((reopened, ex) -> {
            if (ex != null || reopened.getLedgerMetadata().getAllEnsembles()
                    .equals(ledgerHandle.getLedgerMetadata().getAllEnsembles())) {
                return null;
            }
            return reopened;
        });
    }

    public void invalidateLedgerHandle(ReadHandle ledgerHandle) {
        long ledgerId = ledgerHandle.getId();
        LedgerHandle currentLedger = this.currentLedger;

        if (ledgerHandle != currentLedger) {
            // remove handle from ledger cache since we got a (read) error, unless another read already replaced it:
            // that handle would never be closed
            CompletableFuture<ReadHandle> cachedHandle = ledgerCache.get(ledgerId);
            if (cachedHandle != null && cachedHandle.getNow(null) == ledgerHandle) {
                ledgerCache.remove(ledgerId, cachedHandle);
                log.debug().attr("ledgerId", ledgerId).log("Removed ledger read handle from cache");
            }
            ledgerHandle.closeAsync()
                    .exceptionally(ex -> {
                        log.warn().exception(ex).log("Failed to close a Ledger ReadHandle");
                        return null;
                    });
        } else {
            log.debug("Ledger that encountered read error is current ledger");
        }
    }

    @Override
    public void asyncReadEntry(Position position, ReadEntryCallback callback, Object ctx) {
        asyncReadEntry(position, EntryCache.DEFAULT_EXPECTED_READ_COUNT, callback, ctx);
    }

    /**
     * Reads the entry, caching it with the expected read count when it's read from storage, as
     * {@link EntryCache#asyncReadEntry(ReadHandle, Position, int, ReadEntryCallback, Object)} does.
     */
    void asyncReadEntry(Position position, int expectedReadCount, ReadEntryCallback callback, Object ctx) {
        LedgerHandle currentLedger = this.currentLedger;
        log.debug().attr("ledgerId", position.getLedgerId())
                .attr("entryId", position.getEntryId()).log("Reading entry");
        if (isReadFromCurrentLedger(currentLedger, position.getLedgerId())) {
            asyncReadEntry(currentLedger, position, expectedReadCount, callback, ctx);
        } else if (ledgers.containsKey(position.getLedgerId())) {
            getLedgerHandle(position.getLedgerId()).thenAccept(ledger -> asyncReadEntry(ledger, position,
                    expectedReadCount, callback, ctx)).exceptionally(ex -> {
                log.error().attr("position", position).exceptionMessage(ex)
                        .log("Error opening ledger for reading at position");
                callback.readEntryFailed(ManagedLedgerException.getManagedLedgerException(ex.getCause()), ctx);
                return null;
            });
        } else {
            // Not an error of this managed ledger: the entry is either already removed by
            // TTL/retention/truncation, or the caller passed a ledgerId of another topic. Callers get the
            // failure through LedgerNotExistException and handle it themselves, so don't log it at ERROR.
            log.warn().attr("ledgerId", position.getLedgerId())
                    .attr("entryId", position.getEntryId())
                    .log("Failed to get message with ledger:"
                            + " the ledgerId does not belong to this topic or has been deleted");
            callback.readEntryFailed(new LedgerNotExistException("Message not found, "
                    + "the ledgerId does not belong to this topic or has been deleted"), ctx);
        }

    }

    /**
     * Reads every entry from {@code firstEntry} to {@code lastEntry} of the ledger through the entry cache, without a
     * size limit, as a cursor's replay of positions close to each other does with one read. The entries read from
     * storage are cached with the expected read count.
     *
     * @param entriesWanted the entries of the range that the cursor reads, which the entries-read stat counts
     * @param expectedReadCount the expected read count that the entries read from storage are cached with; a
     *                          negative value doesn't cache them
     */
    void asyncReadEntries(long ledgerId, long firstEntry, long lastEntry, int entriesWanted, int expectedReadCount,
                          ReadEntriesCallback callback, Object ctx) {
        // the entries read for the cursor, as each would count when read alone
        mbean.addEntriesReadOneByOne(entriesWanted);
        LedgerHandle currentLedger = this.currentLedger;
        if (isReadFromCurrentLedger(currentLedger, ledgerId)) {
            asyncReadEntries(currentLedger, firstEntry, lastEntry, expectedReadCount, callback, ctx);
        } else if (ledgers.containsKey(ledgerId)) {
            getLedgerHandle(ledgerId).thenAccept(ledger -> asyncReadEntries(ledger, firstEntry, lastEntry,
                    expectedReadCount, callback, ctx)).exceptionally(ex -> {
                log.error().attr("ledgerId", ledgerId).exceptionMessage(ex)
                        .log("Error opening ledger for reading entries");
                callback.readEntriesFailed(ManagedLedgerException.getManagedLedgerException(ex.getCause()), ctx);
                return null;
            });
        } else {
            callback.readEntriesFailed(new LedgerNotExistException("Message not found, "
                    + "the ledgerId does not belong to this topic or has been deleted"), ctx);
        }
    }

    private void asyncReadEntries(ReadHandle ledger, long firstEntry, long lastEntry, int expectedReadCount,
                                  ReadEntriesCallback callback, Object ctx) {
        if (config.getReadEntryTimeoutSeconds() > 0) {
            ReadEntryCallbackWrapper readCallback = ReadEntryCallbackWrapper.create(this, ledger.getId(), firstEntry,
                    callback, ctx, timeoutAtNanos(config.getReadEntryTimeoutSeconds()));
            entryCache.asyncReadEntry(ledger, firstEntry, lastEntry, ManagedLedgerUtils.NO_MAX_SIZE_LIMIT,
                    () -> expectedReadCount, readCallback, ctx);
            registerTimeout(readCallback);
        } else {
            entryCache.asyncReadEntry(ledger, firstEntry, lastEntry, ManagedLedgerUtils.NO_MAX_SIZE_LIMIT,
                    () -> expectedReadCount, callback, ctx);
        }
    }

    private void internalReadFromLedger(ReadHandle ledger, OpReadEntry opReadEntry) {

        // Perform the read
        long firstEntry = opReadEntry.readPosition.getEntryId();
        long lastEntryInLedger;

        Position lastPosition = lastConfirmedEntry;

        if (ledger.getId() == lastPosition.getLedgerId()) {
            lastEntryInLedger = lastPosition.getEntryId();
        } else if (ledger.getId() < lastPosition.getLedgerId()) {
            // Only older ledgers have a final BookKeeper LAC.
            lastEntryInLedger = ledger.getLastAddConfirmed();
        } else {
            // After rollover, BookKeeper and the cache can expose the first entry before the managed
            // ledger confirms it. Keep the cursor here even if the ledger rolls again during this read.
            opReadEntry.updateReadPosition(opReadEntry.readPosition);
            opReadEntry.readUpToLastConfirmedEntry = true;
            opReadEntry.checkReadCompletion();
            return;
        }

        // can read max position entryId
        if (ledger.getId() == opReadEntry.maxPosition.getLedgerId()) {
            lastEntryInLedger = min(opReadEntry.maxPosition.getEntryId(), lastEntryInLedger);
        }

        if (firstEntry > lastEntryInLedger) {
            log.debug().attr("ledgerId", ledger.getId())
                    .attr("lastEntry", lastEntryInLedger)
                    .attr("readEntry", firstEntry)
                    .log("No more messages to read from ledger");

            if (currentLedger == null || ledger.getId() != currentLedger.getId()) {
                // Cursor was placed past the end of one ledger, move it to the
                // beginning of the next ledger
                Long nextLedgerId = ledgers.ceilingKey(ledger.getId() + 1);
                if (nextLedgerId != null) {
                    opReadEntry.updateReadPosition(PositionFactory.create(nextLedgerId, 0));
                } else {
                    opReadEntry.updateReadPosition(PositionFactory.create(ledger.getId() + 1, 0));
                }
            } else {
                opReadEntry.updateReadPosition(opReadEntry.readPosition);
            }

            opReadEntry.readUpToLastConfirmedEntry = ledger.getId() == lastPosition.getLedgerId();
            opReadEntry.checkReadCompletion();
            return;
        }

        long lastEntry = min(firstEntry + opReadEntry.getNumberOfEntriesToRead() - 1, lastEntryInLedger);

        opReadEntry.readUpToLastConfirmedEntry =
                ledger.getId() == lastPosition.getLedgerId() && lastEntry == lastPosition.getEntryId();
        Predicate<Position> skipCondition = opReadEntry.skipCondition;
        if (skipCondition == null) {
            readSequentially(ledger, firstEntry, lastEntry, opReadEntry);
            return;
        }

        // Scan entries and build contiguous read ranges, skipping entries that match the predicate.
        // The scan stops once MAX_BATCHED_READ_RANGES ranges were built; the entries beyond the cap are
        // read by this operation's continuation read (checkReadCompletion), so no entry is skipped.
        List<LongLongPair> ranges = new ArrayList<>();
        LongPredicate shouldSkipEntry = skipEntryTester(ledger, opReadEntry);
        // With batch reads, one request to the bookie reads a range through a small hole - by the
        // bounds of the replay runs - and the entries read in between are released without being
        // delivered. Without batch reads, every entry of a range is a bookie read of its own, so the
        // scan splits the read at every skipped entry.
        long maxMergedHoleDistance = 0;
        long maxMergedRangeEntries = 0;
        if (isBatchReadEnabled()) {
            long averageEntrySize = Math.max(1, getTotalSize() / Math.max(1, getNumberOfEntries()));
            maxMergedHoleDistance = Math.min(MAX_BATCHED_READ_MERGED_HOLE_DISTANCE,
                    1 + MAX_BATCHED_READ_MERGED_HOLE_BYTES / averageEntrySize);
            maxMergedRangeEntries = Math.min(MAX_BATCHED_READ_MERGED_RANGE_ENTRIES,
                    MAX_BATCHED_READ_MERGED_RANGE_BYTES / averageEntrySize);
        }
        List<LongLongPair> mergedHoles = new ArrayList<>();
        boolean windowCapped = buildRanges(firstEntry, lastEntry, shouldSkipEntry, MAX_BATCHED_READ_RANGES,
                ranges, maxMergedHoleDistance, maxMergedRangeEntries, mergedHoles) != -1;

        if (ranges.isEmpty()) {
            // The whole scan window was skipped. If the last scanned position is individually deleted,
            // hop over its deleted range instead of advancing one window at a time.
            final Position nextReadPosition = opReadEntry.cursor
                    .getNextAvailablePosition(PositionFactory.create(ledger.getId(), lastEntry));
            opReadEntry.updateReadPosition(nextReadPosition);
            opReadEntry.checkReadCompletion();
            return;
        }

        if (mergedHoles.isEmpty() && ranges.size() == 1
                && ranges.get(0).leftLong() == firstEntry && ranges.get(0).rightLong() == lastEntry) {
            // A single contiguous range covering the whole scan window: nothing was skipped or merged,
            // read it directly so that the read behaves exactly like a regular sequential read.
            readSequentially(ledger, firstEntry, lastEntry, opReadEntry);
            return;
        }

        // When the whole window is delivered, the cursor read position advances past this position.
        Position lastReadPosition = PositionFactory.create(ledger.getId(),
                windowCapped ? ranges.get(ranges.size() - 1).rightLong() : lastEntry);
        if (windowCapped) {
            // The truncated window no longer reaches the last confirmed entry, so the operation's
            // continuation read fetches the remaining ranges and the delivery content of the read is
            // unchanged (preserves the public ManagedCursor.readEntries(n) count guarantee).
            opReadEntry.readUpToLastConfirmedEntry = false;
        }

        long expectedCount = 0;
        for (LongLongPair range : ranges) {
            expectedCount += range.rightLong() - range.leftLong() + 1;
        }
        // The entries of the merged holes are read with their range but not delivered
        for (LongLongPair hole : mergedHoles) {
            expectedCount -= hole.rightLong() - hole.leftLong() + 1;
        }
        log.debug().attr("ledgerId", ledger.getId())
                .attr("firstEntry", firstEntry)
                .attr("lastEntry", lastEntry)
                .attr("rangeCount", ranges.size())
                .attr("entryCount", expectedCount)
                .log("Reading entries from ledger in ranges");
        // Capture everything that the range submissions need before submitting the first range. Once a
        // submitted range read completes with a failure, opReadEntry may get recycled concurrently with
        // its fields nulled out, so dereferencing it while submitting further ranges could race.
        final IntSupplier expectedReadCount = opReadEntry.cursor::getNumberOfCursorsAtSamePositionOrBefore;
        final long maxSizeBytes = opReadEntry.maxSizeBytes;
        final Object readCtx = opReadEntry.ctx;
        final boolean hasReadEntries = opReadEntry.hasReadEntries();
        BatchReadEntriesCallback callback = new BatchReadEntriesCallback(ranges, expectedCount, opReadEntry,
                lastReadPosition, readCtx, shouldSkipEntry, mergedHoles);
        for (int i = 0; i < ranges.size(); i++) {
            if (callback.shouldStopSubmission()) {
                break;
            }
            LongLongPair range = ranges.get(i);
            callback.onRangeSubmitted();
            // Only the first range of a read with no buffered entries can queue for permits.
            // Later ranges and continuations could wait on permits held by their own read.
            boolean failFastWhenThrottled = hasReadEntries || i > 0;
            // The range itself is the ctx of its read: readEntriesFailed uses it to tell the first
            // range from the later ones, whose failures must not skip entries of the ranges that are
            // still being read (see BatchReadEntriesCallback.readEntriesFailed).
            asyncReadEntry(ledger, range.leftLong(), range.rightLong(), maxSizeBytes, expectedReadCount,
                    callback, range, failFastWhenThrottled);
        }
        callback.submissionFinished();
    }

    /**
     * Reads the window [firstEntry, lastEntry] in a single sequential read, exactly the way a read
     * without a skip condition does; also used for a scan window that a skip condition left contiguous.
     */
    private void readSequentially(ReadHandle ledger, long firstEntry, long lastEntry,
                                  OpReadEntry opReadEntry) {
        log.debug().attr("ledgerId", ledger.getId())
                .attr("firstEntry", firstEntry)
                .attr("lastEntry", lastEntry)
                .log("Reading entries from ledger");
        asyncReadEntry(ledger, firstEntry, lastEntry, opReadEntry, opReadEntry.ctx);
    }

    /**
     * The entry test of a batched skip-read scan: the cursor's {@code isMessageDeleted} check directly
     * when that is the whole skip condition (no Position allocation per scanned entry), the composed
     * skip condition with a shared mutable position otherwise.
     */
    private static LongPredicate skipEntryTester(ReadHandle ledger, OpReadEntry opReadEntry) {
        long ledgerId = ledger.getId();
        if (opReadEntry.skipOnlyMessageDeleted) {
            ManagedCursorImpl cursor = opReadEntry.cursor;
            return entryId -> cursor.isMessageDeleted(ledgerId, entryId);
        }
        Predicate<Position> skipCondition = opReadEntry.skipCondition;
        MutablePositionImpl position = new MutablePositionImpl();
        return entryId -> {
            position.changePositionTo(ledgerId, entryId);
            return skipCondition.test(position);
        };
    }

    /**
     * Scan entry range [firstEntry, lastEntry], skipping entries where skipCondition returns true,
     * and build contiguous read ranges directly.
     *
     * @param firstEntry first entry id to scan (inclusive)
     * @param lastEntry last entry id to scan (inclusive)
     * @param ledgerId the ledger id for building positions
     * @param skipCondition predicate to determine which entries to skip
     * @return list of contiguous [start, end] ranges in ascending order
     */
    @VisibleForTesting
    public static List<LongLongPair> buildRanges(long firstEntry, long lastEntry, long ledgerId,
                                                 Predicate<Position> skipCondition) {
        List<LongLongPair> ranges = new ArrayList<>();
        buildRanges(firstEntry, lastEntry, ledgerId, skipCondition, Integer.MAX_VALUE, ranges);
        return ranges;
    }

    /**
     * Scan entry range [firstEntry, lastEntry], skipping entries where skipCondition returns true, and
     * add the contiguous read ranges in ascending order to {@code ranges} until {@code maxRanges}
     * ranges were built.
     *
     * @return the entry id where the scan stopped, or -1 when the whole window was scanned; the caller
     *         reads the entries beyond that point with its continuation read
     */
    static long buildRanges(long firstEntry, long lastEntry, long ledgerId, Predicate<Position> skipCondition,
                            int maxRanges, List<LongLongPair> ranges) {
        MutablePositionImpl position = new MutablePositionImpl();
        return buildRanges(firstEntry, lastEntry, entryId -> {
            position.changePositionTo(ledgerId, entryId);
            return skipCondition.test(position);
        }, maxRanges, ranges);
    }

    /**
     * Scan entry range [firstEntry, lastEntry], skipping entries where {@code shouldSkipEntry} returns
     * true, and add the contiguous read ranges in ascending order to {@code ranges} until
     * {@code maxRanges} ranges were built.
     *
     * @return the entry id where the scan stopped, or -1 when the whole window was scanned; the caller
     *         reads the entries beyond that point with its continuation read
     */
    static long buildRanges(long firstEntry, long lastEntry, LongPredicate shouldSkipEntry,
                            int maxRanges, List<LongLongPair> ranges) {
        return buildRanges(firstEntry, lastEntry, shouldSkipEntry, maxRanges, ranges, 0, 0,
                new ArrayList<>());
    }

    /**
     * Scan entry range [firstEntry, lastEntry], skipping entries where {@code shouldSkipEntry} returns
     * true, and add the contiguous read ranges in ascending order to {@code ranges} until
     * {@code maxRanges} ranges were built. A skipped run whose distance to the next readable entry is
     * at most {@code maxMergedHoleDistance} does not split the read when the merged range stays within
     * {@code maxMergedRangeEntries} entries: the entries in between are read with the range and
     * released without being delivered, and their intervals are added to {@code mergedHoles}, so that
     * the expected count and the delivery agree even if the skip condition changes before the range
     * read returns. A non-positive {@code maxMergedHoleDistance} splits the read at every skipped
     * entry.
     *
     * <p>The condition reads live state, so it can answer differently to two tests of the same entry.
     * The scan tests every entry at most once: a look-ahead over a skipped run keeps its result, and
     * the scan goes on from the entry it found readable without testing it again. The ranges are
     * therefore ascending and disjoint, and so are the holes - which lie inside one range each - and
     * the entries the ranges read without the holes are exactly the ones the scan found readable.
     *
     * @return the entry id where the scan stopped, or -1 when the whole window was scanned; the caller
     *         reads the entries beyond that point with its continuation read. The scan stops before the
     *         first readable entry that would start a range beyond {@code maxRanges}, so that the
     *         continuation read leaves no readable entry out.
     */
    static long buildRanges(long firstEntry, long lastEntry, LongPredicate shouldSkipEntry,
                            int maxRanges, List<LongLongPair> ranges, long maxMergedHoleDistance,
                            long maxMergedRangeEntries, List<LongLongPair> mergedHoles) {
        long rangeStart = -1;
        long rangeEnd = -1;
        for (long entryId = firstEntry; entryId <= lastEntry; entryId++) {
            if (rangeStart == -1 && ranges.size() == maxRanges) {
                // The cap was reached and no range is open: everything from here on belongs to the
                // continuation read, so the scan can stop without evaluating the predicate.
                return entryId;
            }
            if (!shouldSkipEntry.test(entryId)) {
                // A readable entry: it extends the open range, or starts one
                if (rangeStart == -1) {
                    rangeStart = entryId;
                }
                rangeEnd = entryId;
                continue;
            }
            if (rangeStart == -1) {
                // A skipped entry outside any range: nothing to do
                continue;
            }
            // The next readable entry, or the end of the window when the skipped run is trailing
            long nextEntry = entryId;
            do {
                nextEntry++;
            } while (nextEntry <= lastEntry && shouldSkipEntry.test(nextEntry));
            // From here on the scan does not test any of the entries up to nextEntry again: the
            // look-ahead just did. The condition reads live state and can change while the scan
            // runs, so a second test could disagree with it. A merged hole that ends on an entry
            // which the second test finds skipped would be followed by another hole from the same
            // rangeEnd + 1, whose entries the first hole already counted out of the expected count.
            boolean merged = nextEntry <= lastEntry && nextEntry - rangeEnd <= maxMergedHoleDistance
                    && nextEntry - rangeStart < maxMergedRangeEntries;
            if (merged) {
                // Read through the small hole: the merged range is one request to the bookie, and
                // the entries in between are released without being delivered.
                mergedHoles.add(LongLongImmutablePair.of(rangeEnd + 1, nextEntry - 1));
                // nextEntry is the last entry of the range, as if the scan had tested it readable
                rangeEnd = nextEntry;
                entryId = nextEntry;
                continue;
            }
            // The hole is not read through: the range ends before it
            ranges.add(LongLongImmutablePair.of(rangeStart, rangeEnd));
            rangeStart = -1;
            if (nextEntry > lastEntry) {
                // A trailing skipped run: nothing of the window is left to read
                break;
            }
            if (ranges.size() == maxRanges) {
                // A range starting at nextEntry would be one too many: the scan stops before it,
                // and the continuation read scans from there
                return nextEntry;
            }
            // nextEntry starts the next range, as if the scan had tested it readable
            rangeStart = nextEntry;
            rangeEnd = nextEntry;
            entryId = nextEntry;
        }
        if (rangeStart != -1) {
            ranges.add(LongLongImmutablePair.of(rangeStart, rangeEnd));
        }
        return -1;
    }

    @VisibleForTesting
    public static class BatchReadEntriesCallback implements ReadEntriesCallback {
        private final List<LongLongPair> ranges;
        private final long expectedCount;
        private final List<Entry> entries;
        private final OpReadEntry callback;
        private volatile boolean completed = false;
        private final Position lastReadPosition;
        private final Object readCtx;
        // The scan's entry test, for releasing without delivery the entries that the skip condition
        // skips now, e.g. entries individually deleted while the range read was in flight; null when
        // the batched read was not started by a scan
        private final LongPredicate shouldSkipEntry;
        // The intervals of the entries that the scan skipped but read through with a merged range.
        // They are always released without delivery, by the scan's result and not by the condition's
        // current value: the expected count was reduced by exactly these entries, so delivering one
        // of them - a delayed message whose delivery time passed while the read was in flight, for
        // example - could reach the count while other ranges are still in flight.
        private final List<LongLongPair> mergedHoles;
        private volatile boolean submissionHalted = false;
        // Guarded by this object's monitor. The monitor is only held while mutating this state;
        // OpReadEntry callbacks are always invoked without holding it.
        private int pendingRanges;
        private boolean submissionFinished;
        private ManagedLedgerException firstFailure;

        @VisibleForTesting
        public BatchReadEntriesCallback(List<LongLongPair> ranges, long expectedCount, OpReadEntry callback,
                                        Position lastReadPosition, Object readCtx) {
            this(ranges, expectedCount, callback, lastReadPosition, readCtx, null, List.of());
        }

        public BatchReadEntriesCallback(List<LongLongPair> ranges, long expectedCount, OpReadEntry callback,
                                        Position lastReadPosition, Object readCtx,
                                        LongPredicate shouldSkipEntry, List<LongLongPair> mergedHoles) {
            this.ranges = ranges;
            this.expectedCount = expectedCount;
            this.entries = new ArrayList<>();
            this.callback = callback;
            this.lastReadPosition = lastReadPosition;
            this.readCtx = readCtx;
            this.shouldSkipEntry = shouldSkipEntry;
            this.mergedHoles = mergedHoles;
        }

        /**
         * Whether the submission loop should stop submitting further ranges: either the batched read
         * already completed, or a range read was throttled or failed, and the already submitted ranges
         * deliver their contiguous prefix instead.
         */
        boolean shouldStopSubmission() {
            return completed || submissionHalted;
        }

        void onRangeSubmitted() {
            synchronized (this) {
                pendingRanges++;
            }
        }

        void submissionFinished() {
            final FinalizeAction action;
            final ManagedLedgerException failure;
            synchronized (this) {
                submissionFinished = true;
                action = finalizeIfDoneLocked();
                failure = firstFailure;
            }
            runFinalizeAction(action, failure);
        }

        @Override
        public void readEntriesComplete(List<Entry> entries0, Object ctx) {
            final FinalizeAction action;
            final ManagedLedgerException failure;
            synchronized (this) {
                if (completed) {
                    for (Entry entry : entries0) {
                        entry.release();
                    }
                    return;
                }
                List<Entry> deliverableEntries = entries0;
                if ((shouldSkipEntry != null || !mergedHoles.isEmpty()) && !entries0.isEmpty()) {
                    // The entries of the holes that the scan merged into this range are read with it:
                    // release them without delivering, by the scan's result. This also releases the
                    // entries that the skip condition skips now, which the scan did not skip, e.g.
                    // entries individually deleted while the range read was in flight.
                    boolean anySkipped = false;
                    for (Entry entry : entries0) {
                        if (isSkippedOnArrival(entry.getEntryId())) {
                            anySkipped = true;
                            break;
                        }
                    }
                    if (anySkipped) {
                        deliverableEntries = new ArrayList<>(entries0.size() - 1);
                        for (Entry entry : entries0) {
                            if (isSkippedOnArrival(entry.getEntryId())) {
                                entry.release();
                            } else {
                                deliverableEntries.add(entry);
                            }
                        }
                    }
                }
                entries.addAll(deliverableEntries);
                pendingRanges--;
                boolean allRangesReported = submissionFinished && pendingRanges == 0;
                // If read empty batch from Bookie, we have to complete the call.
                // Otherwise, it maybe blocks forever, see: PR 24515.
                // An arrival that the filters emptied is different: the ranges still in flight can
                // deliver their entries, so keep waiting for them.
                if (!entries0.isEmpty() && entries.size() < expectedCount && !allRangesReported) {
                    return;
                }
                action = completeLocked(null);
                failure = firstFailure;
            }
            runFinalizeAction(action, failure);
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            final FinalizeAction action;
            final ManagedLedgerException failure;
            synchronized (this) {
                if (completed) {
                    return;
                }
                pendingRanges--;
                // A failure of any range other than the first must not finalize the batched read on
                // its own, exactly like a range read rejected by the inflight read limiter: the ranges
                // before it may still be in flight or not all ranges have been submitted yet, and
                // their contiguous prefix can still be delivered. Finalizing with the failure here
                // would hand an empty prefix to OpReadEntry's failure path, which - with
                // autoSkipNonRecoverableData enabled and a NonRecoverableLedgerException - skips the
                // whole window from the read position, including the entries of the earlier ranges
                // that are still being read and would have been delivered. Instead, stop submitting
                // further ranges and wait for the in-flight ones; their prefix is delivered with the
                // failure, and the next read starts at the failed range, so a retry that fails again
                // skips from the failing entry, as it did before batching. Only a failure of the first
                // range takes the immediate path: its entries start at the read position, so the skip
                // starts where the failure is.
                boolean waitForInflightRanges = ctx != ranges.get(0)
                        || exception instanceof TooManyRequestsException;
                if (waitForInflightRanges && (pendingRanges > 0 || !submissionFinished)) {
                    submissionHalted = true;
                    if (firstFailure == null) {
                        firstFailure = exception;
                    }
                    action = finalizeIfDoneLocked();
                    failure = firstFailure;
                } else {
                    action = completeLocked(exception);
                    failure = exception;
                }
            }
            runFinalizeAction(action, failure);
        }

        /**
         * Finalize once the submission loop has finished and every submitted range has reported.
         * Called with the monitor held.
         */
        private FinalizeAction finalizeIfDoneLocked() {
            if (completed || !submissionFinished || pendingRanges > 0) {
                return FinalizeAction.NONE;
            }
            return completeLocked(null);
        }

        /**
         * Mark the batched read completed and decide how to finalize it. Called with the monitor held;
         * sorts the entries so that async range reads completing out of submission order are delivered
         * in order.
         *
         * @param overridingFailure the failure to finalize with, or null to finalize with
         *                          {@link #firstFailure} (a throttled earlier range) when present
         */
        private FinalizeAction completeLocked(ManagedLedgerException overridingFailure) {
            completed = true;
            entries.sort(ManagedCursorImpl.ENTRY_COMPARATOR);
            if (overridingFailure != null || firstFailure != null) {
                return FinalizeAction.FAIL_WITH_PREFIX;
            }
            if (entries.size() < expectedCount) {
                // A range read returned an empty batch before all ranges completed, or all ranges
                // completed with fewer entries than expected. Only deliver the contiguous prefix of
                // the collected entries and let the remaining entries be re-read, otherwise the
                // entries of the incomplete ranges would be skipped silently.
                return FinalizeAction.COMPLETE_PREFIX;
            }
            return FinalizeAction.COMPLETE_ALL;
        }

        /**
         * Invoke the OpReadEntry callbacks with the read context the batched read was started with.
         * This must always run without holding the monitor of this callback: the callbacks reach
         * dispatcher code that synchronizes on the dispatcher monitor, while the thread submitting the
         * range reads may hold the dispatcher monitor and call into this callback synchronously on
         * cache hits. Holding this monitor across the callback could therefore deadlock the two
         * threads.
         */
        private void runFinalizeAction(FinalizeAction action, ManagedLedgerException failure) {
            switch (action) {
                case NONE:
                    return;
                case COMPLETE_ALL:
                    // If we want to read [1, 2, 3, 4, 5], but we only read [1, 2, 3], [4,5] are filtered,
                    // so we need to pass the `lastReadPosition([5])` to make sure the cursor read position
                    // is correct.
                    callback.readEntriesCompleteGuarded(entries, lastReadPosition, readCtx);
                    return;
                case COMPLETE_PREFIX:
                    callback.readEntriesCompleteGuarded(filterEntries(), null, readCtx);
                    return;
                case FAIL_WITH_PREFIX:
                    // If there are entries been read success, try to let the read operation success as
                    // possible: the guarded call advances the read position past the contiguous prefix.
                    callback.readEntriesFailedGuarded(filterEntries(), failure, readCtx);
                    return;
                default:
                    throw new IllegalStateException("Unexpected action: " + action);
            }
        }

        private enum FinalizeAction {
            NONE,
            COMPLETE_ALL,
            COMPLETE_PREFIX,
            FAIL_WITH_PREFIX
        }

        /**
         * Whether an entry that a range read returns must be released without delivery: an entry of
         * a hole that the scan read through, by the scan's result and not by the skip condition's
         * current value (which may have changed while the read was in flight), or an entry that the
         * skip condition skips now, e.g. one individually deleted while the read was in flight.
         */
        private boolean isSkippedOnArrival(long entryId) {
            return isMergedHoleEntry(entryId) || shouldSkipEntry != null && shouldSkipEntry.test(entryId);
        }

        /** Whether the entry is in one of the holes that the scan read through with a range. */
        private boolean isMergedHoleEntry(long entryId) {
            int low = 0;
            int high = mergedHoles.size() - 1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                LongLongPair hole = mergedHoles.get(mid);
                if (entryId < hole.leftLong()) {
                    high = mid - 1;
                } else if (entryId > hole.rightLong()) {
                    low = mid + 1;
                } else {
                    return true;
                }
            }
            return false;
        }

        /**
         * Filter the entries that have been read success. The entries must be sorted by position first.
         * <p>
         * If we want to read [1, 2, 3, 4, 5], but only read [1, 2, 4, 5] successfully, [3] is read failed,
         * only return [1,2] to the caller, to make sure the read operation success as possible
         * and keep the ordering guarantee.
         *
         * @return filtered entries
         */
        private List<Entry> filterEntries() {
            if (entries.isEmpty()) {
                return Collections.emptyList();
            }
            List<Entry> entries0 = new ArrayList<>();
            int rangeIdx = 0;
            long expectedEntryId = ranges.get(rangeIdx).leftLong();
            long rangeEnd = ranges.get(rangeIdx).rightLong();
            int entryIdx = 0;
            while (entryIdx < entries.size()) {
                Entry entry = entries.get(entryIdx);
                // The entries that were filtered on arrival are not delivered: hop over their ids,
                // so that only a genuinely missing entry ends the prefix.
                while (expectedEntryId < entry.getEntryId() && isSkippedOnArrival(expectedEntryId)) {
                    expectedEntryId++;
                }
                if (entry.getEntryId() != expectedEntryId) {
                    break;
                }
                entries0.add(entry);
                entryIdx++;
                if (expectedEntryId == rangeEnd) {
                    rangeIdx++;
                    if (rangeIdx >= ranges.size()) {
                        break;
                    }
                    expectedEntryId = ranges.get(rangeIdx).leftLong();
                    rangeEnd = ranges.get(rangeIdx).rightLong();
                } else {
                    expectedEntryId++;
                }
            }
            // Release the entries that are not in the result.
            for (int i = entryIdx; i < entries.size(); i++) {
                entries.get(i).release();
            }
            return entries0;
        }
    }

    /**
     * Reads the range after a cursor's read of {@code [firstEntry, lastEntry]} ahead into the entry cache, as many
     * entries as the read, within the ledger and the entries that the read may see, see
     * {@link ManagedLedgerConfig#isReadAheadEnabled()}.
     */
    private Runnable readAhead(ReadHandle ledger, long firstEntry, long lastEntry, OpReadEntry opReadEntry) {
        ManagedCursorImpl cursor = opReadEntry.cursor;
        // Tiered storage's reads have read-ahead of their own
        if (cursor == null || ledger instanceof OffloadedLedgerHandle) {
            return null;
        }
        long lastVisibleEntry;
        Position lastPosition = lastConfirmedEntry;
        if (ledger.getId() == lastPosition.getLedgerId()) {
            lastVisibleEntry = lastPosition.getEntryId();
        } else {
            lastVisibleEntry = ledger.getLastAddConfirmed();
        }
        Position maxPosition = opReadEntry.maxPosition;
        if (maxPosition != null) {
            if (maxPosition.getLedgerId() < ledger.getId()) {
                return null;
            }
            if (maxPosition.getLedgerId() == ledger.getId()) {
                lastVisibleEntry = min(lastVisibleEntry, maxPosition.getEntryId());
            }
        }
        long nextEntry = lastEntry + 1;
        if (nextEntry > lastVisibleEntry) {
            return null;
        }
        // The cursor skips the next entry, such as an individually deleted one, so its next read starts elsewhere
        if (opReadEntry.skipCondition != null && (opReadEntry.skipOnlyMessageDeleted
                ? cursor.isMessageDeleted(ledger.getId(), nextEntry)
                : opReadEntry.skipCondition.test(PositionFactory.create(ledger.getId(), nextEntry)))) {
            return null;
        }
        long nextLastEntry = min(nextEntry + (lastEntry - firstEntry), lastVisibleEntry);
        long maxSizeBytes = opReadEntry.maxSizeBytes;
        Position readAheadPosition = PositionFactory.create(ledger.getId(), nextEntry);
        return () -> {
            // The entries read ahead are expected to be read by the cursors at their position or before it, which
            // includes the cursors between this cursor and them
            IntSupplier expectedReadCount = cacheEvictionByExpectedReadCount
                    ? () -> {
                        int numberOfCursors =
                                activeCursors.getNumberOfCursorsAtPositionOrBefore(cursor, readAheadPosition);
                        return numberOfCursors > 0 ? numberOfCursors : EntryImpl.NO_EXPECTED_READ_COUNT;
                    }
                    : cursor::getNumberOfCursorsAtSamePositionOrBefore;
            ManagedCursorImpl.ReadAheadToken readAhead;
            try {
                readAhead = cursor.tryStartReadAhead();
            } catch (Throwable t) {
                log.debug().attr("ledgerId", ledger.getId()).exceptionMessage(t).log("Couldn't read ahead");
                return;
            }
            if (readAhead == null) {
                return;
            }
            boolean started = false;
            try {
                // Checked after the cheaper conditions, since it takes the active cursors' lock: the cache wouldn't
                // keep the entries that the cursor reads
                BooleanSupplier cacheKeepsEntries = () -> cursor.getNumberOfCursorsAtSamePositionOrBefore() > 0;
                started = entryCache.readAhead(ledger, nextEntry, nextLastEntry, maxSizeBytes, cacheKeepsEntries,
                        expectedReadCount, () -> cursor.readAheadCompleted(readAhead));
            } catch (Throwable t) {
                // A read ahead is best effort
                log.debug().attr("ledgerId", ledger.getId()).exceptionMessage(t).log("Couldn't read ahead");
            } finally {
                if (!started) {
                    cursor.readAheadCompleted(readAhead);
                }
            }
        };
    }

    protected void asyncReadEntry(ReadHandle ledger, Position position, ReadEntryCallback callback, Object ctx) {
        asyncReadEntry(ledger, position, EntryCache.DEFAULT_EXPECTED_READ_COUNT, callback, ctx);
    }

    protected void asyncReadEntry(ReadHandle ledger, Position position, int expectedReadCount,
                                  ReadEntryCallback callback, Object ctx) {
        mbean.addEntriesRead(1);
        ReadEntryCallbackWrapper readCallback = config.getReadEntryTimeoutSeconds() > 0
                ? ReadEntryCallbackWrapper.create(this, position.getLedgerId(), position.getEntryId(), callback,
                        ctx, timeoutAtNanos(config.getReadEntryTimeoutSeconds()))
                : null;
        readEntryWithTimeout(readCallback, () -> entryCache.asyncReadEntry(ledger, position, expectedReadCount,
                readCallback != null ? readCallback : callback, ctx));
    }

    protected void asyncReadEntry(ReadHandle ledger, long firstEntry, long lastEntry, OpReadEntry opReadEntry,
            Object ctx) {
        // Captured before the read, which may complete on this thread and recycle the operation; started after it, so
        // that the read takes its in-flight-read permits before the read ahead
        Runnable readAhead = config.isReadAheadEnabled() ? readAhead(ledger, firstEntry, lastEntry, opReadEntry) : null;
        IntSupplier expectedReadCount = opReadEntry.cursor::getNumberOfCursorsAtSamePositionOrBefore;
        ReadEntryCallbackWrapper readCallback = config.getReadEntryTimeoutSeconds() > 0
                ? ReadEntryCallbackWrapper.create(this, ledger.getId(), firstEntry, opReadEntry, ctx,
                        timeoutAtNanos(config.getReadEntryTimeoutSeconds()))
                : null;
        // A continuation must return its buffered entries if it would have to wait for permits they may hold.
        readEntryWithTimeout(readCallback, () -> entryCache.asyncReadEntry(ledger, firstEntry, lastEntry,
                opReadEntry.maxSizeBytes, expectedReadCount,
                readCallback != null ? readCallback : opReadEntry, ctx, opReadEntry.hasReadEntries()));
        if (readAhead != null) {
            try {
                readAhead.run();
            } catch (Throwable t) {
                log.debug().attr("ledgerId", ledger.getId()).exceptionMessage(t).log("Couldn't read ahead");
            }
        }
    }

    private static long timeoutAtNanos(long timeoutSec) {
        return System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSec);
    }

    /**
     * Read a single range of a batched skip-read. Takes the read budget and expected read count as
     * parameters instead of reading them from an OpReadEntry, since the OpReadEntry may get recycled
     * concurrently once a previously submitted range read fails.
     *
     * @param failFastWhenThrottled fail the range read with {@link TooManyRequestsException} when the
     *                              inflight-read permits are not immediately available, instead of
     *                              queueing for them
     */
    protected void asyncReadEntry(ReadHandle ledger, long firstEntry, long lastEntry, long maxSizeBytes,
                                  IntSupplier expectedReadCount, ReadEntriesCallback callback, Object ctx,
                                  boolean failFastWhenThrottled) {
        ReadEntryCallbackWrapper readCallback = config.getReadEntryTimeoutSeconds() > 0
                ? ReadEntryCallbackWrapper.create(this, ledger.getId(), firstEntry, callback, ctx,
                        timeoutAtNanos(config.getReadEntryTimeoutSeconds()))
                : null;
        readEntryWithTimeout(readCallback, () -> entryCache.asyncReadEntry(ledger, firstEntry, lastEntry,
                maxSizeBytes, expectedReadCount, readCallback != null ? readCallback : callback, ctx,
                failFastWhenThrottled));
    }

    /**
     * Executes the cache read and registers the timeout callback afterwards: the registration must
     * happen after the read was issued, since the wrapper's completion-state CAS treats a synchronous
     * cache-hit completion as already completed.
     */
    private void readEntryWithTimeout(ReadEntryCallbackWrapper readCallback, Runnable readExecution) {
        readExecution.run();
        registerTimeout(readCallback);
    }

    private void registerTimeout(ReadEntryCallbackWrapper readCallback) {
        if (readCallback == null) {
            return;
        }
        try {
            if (readCallback.registerTimeout()) {
                factory.getReadEntryTimeoutTracker().add(readCallback);
            }
        } catch (Throwable t) {
            // The read was already submitted: report through the wrapper, whose completion guard
            // also coordinates the storage callbacks and the timeout
            readCallback.notifyRegistrationFailed(ManagedLedgerException.getManagedLedgerException(t));
        }
    }

    static final class ReadEntryCallbackWrapper implements ReadEntryCallback, ReadEntriesCallback {

        private static final int WAITING = 0;
        private static final int TRACKED = 1;
        private static final int COMPLETED = 2;
        private static final AtomicIntegerFieldUpdater<ReadEntryCallbackWrapper> STATE_UPDATER =
                AtomicIntegerFieldUpdater.newUpdater(ReadEntryCallbackWrapper.class, "completionState");

        final ReadEntryCallback readEntryCallback;
        final ReadEntriesCallback readEntriesCallback;
        final ManagedLedgerImpl managedLedger;
        final String managedLedgerName;
        final long ledgerId;
        final long entryId;
        final long timeoutAtNanos;
        final Object cntx;
        private volatile int completionState;

        private ReadEntryCallbackWrapper(ManagedLedgerImpl managedLedger, long ledgerId, long entryId,
                                         ReadEntryCallback readEntryCallback, ReadEntriesCallback readEntriesCallback,
                                         Object ctx, long timeoutAtNanos) {
            this.managedLedger = managedLedger;
            this.managedLedgerName = managedLedger.name;
            this.ledgerId = ledgerId;
            this.entryId = entryId;
            this.readEntryCallback = readEntryCallback;
            this.readEntriesCallback = readEntriesCallback;
            this.cntx = ctx;
            this.timeoutAtNanos = timeoutAtNanos;
        }

        static ReadEntryCallbackWrapper create(ManagedLedgerImpl managedLedger, long ledgerId, long entryId,
                                               ReadEntryCallback callback, Object ctx, long timeoutAtNanos) {
            return new ReadEntryCallbackWrapper(managedLedger, ledgerId, entryId, callback, null, ctx, timeoutAtNanos);
        }

        static ReadEntryCallbackWrapper create(ManagedLedgerImpl managedLedger, long ledgerId, long entryId,
                                               ReadEntriesCallback callback, Object ctx, long timeoutAtNanos) {
            return new ReadEntryCallbackWrapper(managedLedger, ledgerId, entryId, null, callback, ctx, timeoutAtNanos);
        }

        @Override
        public void readEntryComplete(Entry entry, Object ctx) {
            if (complete()) {
                readEntryCallback.readEntryComplete(entry, cntx);
            } else {
                slog.debug().attr("ledgerId", ledgerId).attr("entryId", entryId).log("Read entry already completed");
                releaseUnread(entry);
            }
        }

        @Override
        public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
            if (complete()) {
                readEntryCallback.readEntryFailed(exception, cntx);
            } else {
                slog.debug().attr("ledgerId", ledgerId).attr("entryId", entryId).log("Read entry already completed");
            }
        }

        @Override
        public void readEntriesComplete(List<Entry> returnedEntries, Object ctx) {
            if (complete()) {
                readEntriesCallback.readEntriesComplete(returnedEntries, cntx);
            } else {
                slog.debug().attr("ledgerId", ledgerId).attr("entryId", entryId).log("Read entry already completed");
                returnedEntries.forEach(ReadEntryCallbackWrapper::releaseUnread);
            }
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            if (complete()) {
                readEntriesCallback.readEntriesFailed(exception, cntx);
            } else {
                slog.debug().attr("ledgerId", ledgerId).attr("entryId", entryId).log("Read entry already completed");
            }
        }

        // nobody reads an entry of a read that timed out, so its expected reads remain for the reads that do;
        // the late batch may carry null slots (a mixed range-cache read leaves a slot null when its entry never
        // arrived), which {@link EntryImpl#releaseDiscarded} tolerates, unlike a plain release
        private static void releaseUnread(Entry entry) {
            EntryImpl.releaseDiscarded(entry);
        }

        boolean isCompleted() {
            return completionState == COMPLETED;
        }

        boolean registerTimeout() {
            return STATE_UPDATER.compareAndSet(this, WAITING, TRACKED);
        }

        boolean triggerReadTimeout(ManagedLedgerException exception) {
            if (!STATE_UPDATER.compareAndSet(this, TRACKED, COMPLETED)) {
                return false;
            }
            try {
                managedLedger.getExecutor().execute(() -> notifyReadFailed(exception));
            } catch (RejectedExecutionException e) {
                // The executor is shutting down: notify inline. The wrapper is already COMPLETED, so
                // a late completion cannot deliver a second notification.
                notifyReadFailed(exception);
            }
            return true;
        }

        private void notifyReadFailed(ManagedLedgerException exception) {
            if (readEntryCallback != null) {
                readEntryCallback.readEntryFailed(exception, cntx);
            } else if (readEntriesCallback != null) {
                readEntriesCallback.readEntriesFailed(exception, cntx);
            }
        }

        /**
         * Reports a failure of the read's bookkeeping through the wrapper's own completion guard, so a
         * late storage completion or timeout cannot deliver a second notification on a callback that
         * has already been recycled. Unlike {@link #notifyReadFailed}, this transitions to COMPLETED.
         */
        void notifyRegistrationFailed(ManagedLedgerException exception) {
            if (readEntryCallback != null) {
                readEntryFailed(exception, cntx);
            } else {
                readEntriesFailed(exception, cntx);
            }
        }

        private boolean complete() {
            return STATE_UPDATER.getAndSet(this, COMPLETED) != COMPLETED;
        }

    }

    @Override
    public ManagedLedgerMXBean getStats() {
        return mbean;
    }

    public boolean hasMoreEntries(Position position) {
        Position lastPos = lastConfirmedEntry;
        boolean result = position.compareTo(lastPos) <= 0;
        log.debug().attr("position", position)
                .attr("lastPosition", lastPos)
                .attr("result", result)
                .log("hasMoreEntries");
        return result;
    }

    // slowest reader position is earliest mark delete position when cacheEvictionByMarkDeletedPosition=true
    // it is the earliest read position when cacheEvictionByMarkDeletedPosition=false
    private void invalidateEntriesUpToSlowestReaderPosition() {
        if (entryCache.getSize() <= 0 || cacheEvictionByExpectedReadCount
                || !cacheEvictionScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            executor.execute(() -> {
                // A rewind can supersede a forward move while this task is queued. Clear the flag before
                // sampling so an update after the snapshot can schedule the next eviction.
                cacheEvictionScheduled.set(false);
                Position slowest = activeCursors.getSlowestCursorPosition();
                if (slowest == null || slowest == PositionFactory.LATEST) {
                    entryCache.clear();
                } else {
                    entryCache.invalidateEntries(slowest);
                }
            });
        } catch (RejectedExecutionException rejected) {
            cacheEvictionScheduled.set(false);
            log.debug().exception(rejected).log("Could not schedule cache eviction");
        }
    }

    void onCursorMarkDeletePositionUpdated(ManagedCursorImpl cursor, Position newPosition) {
        if (config.isCacheEvictionByMarkDeletedPosition()) {
            updateActiveCursor(cursor, newPosition);
        }
        if (!cursor.isDurable()) {
            // non-durable cursors aren't tracked for trimming
            return;
        }
        Pair<Position, Position> pair = cursors.cursorUpdated(cursor, newPosition);
        if (pair == null) {
            // Cursor has been removed in the meantime
            trimConsumedLedgersInBackground();
            return;
        }

        Position previousSlowestReader = pair.getLeft();
        Position currentSlowestReader = pair.getRight();

        if (previousSlowestReader.compareTo(currentSlowestReader) == 0) {
            // The slowest consumer has not changed position. Nothing to do right now
            return;
        }

        // Only trigger a trimming when switching to the next ledger
        if (previousSlowestReader.getLedgerId() != newPosition.getLedgerId()) {
            trimConsumedLedgersInBackground();
        }
    }

    private void updateActiveCursor(ManagedCursorImpl cursor, Position newPosition) {
        // The cursor publishes its position before notifying us. An active cursor has already been registered,
        // and any later activation will snapshot that published position, so ordinary reads need no monitor.
        if (cursor.isActive()) {
            updateActiveCursorPosition(cursor, newPosition);
            return;
        }
        // Activation snapshots the position and adds the cursor before publishing its active flag. Serialize
        // an inactive cursor's notification with those steps so it cannot be lost before the insertion.
        synchronized (activeCursors) {
            // Waiting can make the notification's argument stale. Reconcile with the published position,
            // and retry if an active update overtakes this snapshot before it reaches the container.
            Position currentPosition;
            do {
                currentPosition = getCursorPositionForCacheEviction(cursor);
                updateActiveCursorPosition(cursor, currentPosition);
            } while (!currentPosition.equals(getCursorPositionForCacheEviction(cursor)));
        }
    }

    private Position getCursorPositionForCacheEviction(ManagedCursor cursor) {
        Position position = config.isCacheEvictionByMarkDeletedPosition()
                ? cursor.getMarkDeletedPosition() : cursor.getReadPosition();
        return position != null ? position : PositionFactory.EARLIEST;
    }

    private void updateActiveCursorPosition(ManagedCursorImpl cursor, Position newPosition) {
        Pair<Position, Position> slowestPositions;
        if (!config.isCacheEvictionByMarkDeletedPosition()) {
            slowestPositions = activeCursors.refreshReadPosition(cursor);
        } else if (cacheEvictionByExpectedReadCount) {
            activeCursors.updateCursor(cursor, newPosition);
            return;
        } else {
            slowestPositions = activeCursors.cursorUpdated(cursor, newPosition);
        }
        if (slowestPositions != null && !slowestPositions.getLeft().equals(slowestPositions.getRight())) {
            invalidateEntriesUpToSlowestReaderPosition();
        }
    }

    public void onCursorReadPositionUpdated(ManagedCursorImpl cursor, Position newReadPosition) {
        if (!config.isCacheEvictionByMarkDeletedPosition()) {
            updateActiveCursor(cursor, newReadPosition);
        }
    }

    Position startReadOperationOnLedger(Position position) {
        Long ledgerId = ledgers.ceilingKey(position.getLedgerId());
        if (ledgerId != null && ledgerId != position.getLedgerId()) {
            // The ledger pointed by this position does not exist anymore. It was deleted because it was empty. We need
            // to skip on the next available ledger
            position = PositionFactory.create(ledgerId, 0);
        }

        return position;
    }

    /**
     * Runs a cursor's check for new entries after about {@code delayMillis}, in one scheduled task with the other
     * cursors' checks that fall due at about the same time.
     */
    void scheduleNewEntriesCheck(Runnable check, long delayMillis) {
        newEntriesChecks.schedule(check, delayMillis);
    }

    void notifyCursors() {
        while (true) {
            final ManagedCursorImpl waitingCursor = waitingCursors.poll();
            if (waitingCursor == null) {
                break;
            }
            waitingCursor.notifyWaitingCursorDequeued();
            try {
                executor.execute(waitingCursor::notifyEntriesAvailable);
            } catch (RejectedExecutionException e) {
                // Termination can finish inline during shutdown. The cursor is already off the wait queue.
                waitingCursor.notifyEntriesAvailable();
            }
        }
    }

    void notifyWaitingEntryCallBacks() {
        while (true) {
            final WaitingEntryCallBack cb = waitingEntryCallBacks.poll();
            if (cb == null) {
                break;
            }

            executor.execute(cb::entriesAvailable);
        }
    }

    public void addWaitingEntryCallBack(WaitingEntryCallBack cb) {
        this.waitingEntryCallBacks.add(cb);
    }

    public CompletableFuture<Void> maybeUpdateCursorBeforeTrimmingConsumedLedger() {
        List<CompletableFuture<Void>> cursorMarkDeleteFutures = new ArrayList<>();
        for (ManagedCursor cursor : cursors) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            cursorMarkDeleteFutures.add(future);

            // Snapshot positions into a local variables to avoid race condition.
            Position markDeletedPosition = cursor.getMarkDeletedPosition();
            Position lastAckedPosition = markDeletedPosition;
            LedgerInfo curPointedLedger   = ledgers.get(lastAckedPosition.getLedgerId());
            LedgerInfo nextPointedLedger = Optional.ofNullable(ledgers.higherEntry(lastAckedPosition.getLedgerId()))
                    .map(Map.Entry::getValue).orElse(null);

            if (curPointedLedger != null) {
                if (nextPointedLedger != null) {
                    if (lastAckedPosition.getEntryId() != -1
                            && lastAckedPosition.getEntryId() + 1 >= curPointedLedger.getEntries()) {
                        lastAckedPosition = PositionFactory.create(nextPointedLedger.getLedgerId(), -1);
                    }
                } else {
                    log.debug().attr("cursor", cursor)
                            .log("No need to reset cursor, current ledger is the last ledger");
                }
            } else {
                // It's possible that the ledger at the mark-deleted position is empty and has been deleted already.
                log.debug().attr("cursor", cursor)
                        .log("Cursor mark-deleted position ledger does not exist"
                                + " in the managed-ledger");
            }

            int compareResult = lastAckedPosition.compareTo(markDeletedPosition);
            if (compareResult > 0) {
                Position finalPosition = lastAckedPosition;
                log.info().attr("cursor", cursor)
                        .attr("from", markDeletedPosition)
                        .attr("to", lastAckedPosition)
                        .log("Mark deleting cursor since ledger consumed completely");
                long startPersistMdPosition = System.currentTimeMillis();
                cursor.asyncMarkDelete(lastAckedPosition, null, new MarkDeleteCallback() {
                    @Override
                    public void markDeleteComplete(Object ctx) {
                        log.info().attr("cursor", cursor)
                                .attr("position", finalPosition)
                                .attr("cost ms", System.currentTimeMillis() - startPersistMdPosition)
                                .log("Successfully persisted cursor position");
                        future.complete(null);
                    }

                    @Override
                    public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                        log.warn().attr("cursor", cursor)
                                .attr("from", cursor.getMarkDeletedPosition())
                                .attr("to", finalPosition)
                                .exception(exception).log("Failed to mark delete");
                        future.completeExceptionally(exception);
                    }
                }, null);
            } else if (compareResult == 0) {
                log.debug().attr("cursor", cursor)
                        .attr("markDeletePosition", markDeletedPosition)
                        .log("No need to reset cursor, last acked position equals to current mark-delete position");
                future.complete(null);
            } else {
                // Should not happen
                log.warn().attr("markDeletePosition", markDeletedPosition)
                        .attr("attemptedPosition", lastAckedPosition)
                        .log("Ledger rollover tries to mark delete an already mark-deleted position");
                future.complete(null);
            }
        }
        return FutureUtil.waitForAll(cursorMarkDeleteFutures);
    }

    private void trimConsumedLedgersInBackground() {
        trimConsumedLedgersInBackground(Futures.NULL_PROMISE);
    }

    @Override
    public void trimConsumedLedgersInBackground(CompletableFuture<?> promise) {
        executor.execute(() -> internalTrimConsumedLedgers(promise));
    }

    public void trimConsumedLedgersInBackground(boolean isTruncate, CompletableFuture<?> promise) {
        executor.execute(() -> internalTrimLedgers(isTruncate, promise));
    }

    private void scheduleDeferredTrimming(boolean isTruncate, CompletableFuture<?> promise) {
        scheduledExecutor.schedule(() -> trimConsumedLedgersInBackground(isTruncate, promise),
                100, TimeUnit.MILLISECONDS);
    }

    public void maybeOffloadInBackground(CompletableFuture<Position> promise) {
        if (promise == AUTOMATIC_OFFLOAD_TRIGGER) {
            if (automaticOffloadTriggerController.requestRun()) {
                startAutomaticOffload();
            }
            return;
        }

        maybeOffloadInBackground(promise, OffloadRequestSource.EXPLICIT);
    }

    private void startAutomaticOffload() {
        CompletableFuture<Position> automaticOffloadCompletion = new CompletableFuture<>();
        automaticOffloadCompletion.whenComplete((res, ex) -> finishAutomaticOffload(ex));
        try {
            maybeOffloadInBackground(automaticOffloadCompletion, OffloadRequestSource.AUTOMATIC);
        } catch (Throwable t) {
            failOffload(automaticOffloadCompletion, t);
        }
    }

    private void maybeOffloadInBackground(CompletableFuture<Position> promise, OffloadRequestSource source) {
        try {
            Optional<OffloadThresholds> offloadThresholds = getOffloadThresholds();
            if (offloadThresholds.isEmpty()) {
                if (source == OffloadRequestSource.AUTOMATIC) {
                    promise.complete(PositionFactory.LATEST);
                }
                return;
            }

            OffloadThresholds thresholds = offloadThresholds.get();
            executor.execute(() -> {
                try {
                    maybeOffload(thresholds.thresholdInBytes(), thresholds.thresholdInSeconds(), promise, source);
                } catch (Throwable t) {
                    // Complete the promise so that an automatic offload run is not left running forever.
                    failOffload(promise, t);
                }
            });
        } catch (Throwable t) {
            failOffload(promise, t);
        }
    }

    /**
     * Completes an offload promise with a failure that was thrown instead of being reported through the promise.
     * Such a failure is unexpected, apart from executor rejection on shutdown, so it is logged at WARN level:
     * the automatic offload completion handler logs the failures it receives only at DEBUG level.
     */
    private void failOffload(CompletableFuture<Position> promise, Throwable t) {
        if (t instanceof RejectedExecutionException) {
            log.debug().exception(t).log("Offload task was rejected");
        } else {
            log.warn().exception(t).log("Unexpected failure while offloading ledgers");
        }
        promise.completeExceptionally(t);
    }

    private Optional<OffloadThresholds> getOffloadThresholds() {
        Optional<OffloadPolicies> optionalOffloadPolicies = getOffloadPoliciesIfAppendable();
        if (optionalOffloadPolicies.isEmpty()) {
            return Optional.empty();
        }

        final OffloadPolicies policies = optionalOffloadPolicies.get();
        final long offloadThresholdInBytes =
                Optional.ofNullable(policies.getManagedLedgerOffloadThresholdInBytes()).orElse(-1L);
        final long offloadThresholdInSeconds =
                Optional.ofNullable(policies.getManagedLedgerOffloadThresholdInSeconds()).orElse(-1L);
        if (offloadThresholdInBytes >= 0 || offloadThresholdInSeconds >= 0) {
            return Optional.of(new OffloadThresholds(offloadThresholdInBytes, offloadThresholdInSeconds));
        }

        return Optional.empty();
    }

    private void finishAutomaticOffload(Throwable exception) {
        if (exception != null) {
            log.debug().exception(exception).log("Failed to automatically offload ledgers");
        }
        if (automaticOffloadTriggerController.completeRun()) {
            startAutomaticOffload();
        }
    }

    private void maybeOffload(long offloadThresholdInBytes, long offloadThresholdInSeconds,
                              CompletableFuture<Position> finalPromise, OffloadRequestSource source) {
        if (!ownsLedgerData()) {
            if (source == OffloadRequestSource.AUTOMATIC) {
                finalPromise.complete(PositionFactory.LATEST);
            } else {
                finalPromise.completeExceptionally(new ManagedLedgerException(
                        "Offload is not supported for a managed ledger that does not own its ledgers"));
            }
            return;
        }
        if (getOffloadPoliciesIfAppendable().isEmpty()) {
            String msg = String.format("[%s] Nothing to offload due to offloader or offloadPolicies is NULL", name);
            finalPromise.completeExceptionally(new IllegalArgumentException(msg));
            return;
        }

        if (offloadThresholdInBytes < 0 && offloadThresholdInSeconds < 0) {
            String msg = String.format("[%s] Nothing to offload due to [managedLedgerOffloadThresholdInBytes] and "
                    + "[managedLedgerOffloadThresholdInSeconds] less than 0.", name);
            finalPromise.completeExceptionally(new IllegalArgumentException(msg));
            return;
        }

        if (!offloadMutex.tryLock()) {
            try {
                scheduledExecutor.schedule(() -> maybeOffloadInBackground(finalPromise, source),
                        100, TimeUnit.MILLISECONDS);
            } catch (RuntimeException e) {
                finalPromise.completeExceptionally(e);
            }
            return;
        }

        CompletableFuture<Position> unlockingPromise = new CompletableFuture<>();
        unlockingPromise.whenComplete((res, ex) -> {
            offloadMutex.unlock();
            if (ex != null) {
                finalPromise.completeExceptionally(ex);
            } else {
                finalPromise.complete(res);
            }
        });

        long sizeSummed = 0;
        long toOffloadSize = 0;
        long alreadyOffloadedSize = 0;
        ConcurrentLinkedDeque<LedgerInfo> toOffload = new ConcurrentLinkedDeque<>();
        final long offloadTimeThresholdMillis = TimeUnit.SECONDS.toMillis(offloadThresholdInSeconds);

        for (Map.Entry<Long, LedgerInfo> e : ledgers.descendingMap().entrySet()) {
            final LedgerInfo info = e.getValue();
            // Skip current active ledger, an active ledger can't be offloaded.
            // Can't `info.getLedgerId() == currentLedger.getId()` here, trigger offloading is before create ledger.
            if (info.getTimestamp() == 0L || isLedgerAwaitingDurableTermination(info.getLedgerId())) {
                continue;
            }

            final long size = info.getSize();
            final long timestamp = info.getTimestamp();
            final long now = System.currentTimeMillis();
            sizeSummed += size;

            final boolean alreadyOffloaded = info.hasOffloadContext() && info.getOffloadContext().isComplete();
            if (alreadyOffloaded) {
                alreadyOffloadedSize += size;
            } else {
                if ((offloadThresholdInBytes >= 0 && sizeSummed > offloadThresholdInBytes)
                        || (offloadTimeThresholdMillis >= 0 && now - timestamp >= offloadTimeThresholdMillis)) {
                    toOffloadSize += size;
                    toOffload.addFirst(info);
                }
            }
        }

        if (toOffload.size() > 0) {
            log.info().attr("ledgers", toOffload.stream().map(LedgerInfo::getLedgerId).collect(Collectors.toList()))
                    .attr("totalSize", sizeSummed)
                    .attr("alreadyOffloaded", alreadyOffloadedSize)
                    .attr("toOffload", toOffloadSize)
                    .log("Going to automatically offload ledgers");
            offloadLoop(unlockingPromise, toOffload, PositionFactory.LATEST, Optional.empty());
        } else {
            // offloadLoop will complete immediately with an empty list to offload
            log.debug().attr("totalSize", sizeSummed)
                    .attr("alreadyOffloaded", alreadyOffloadedSize)
                    .attr("thresholdBytes", offloadThresholdInBytes)
                    .attr("thresholdSeconds", TimeUnit.MILLISECONDS.toSeconds(offloadTimeThresholdMillis))
                    .log("Nothing to offload");
            unlockingPromise.complete(PositionFactory.LATEST);
        }
    }

    private boolean isLedgerAwaitingDurableTermination(long ledgerId) {
        LedgerHandle handle = currentLedger;
        return state == State.Terminated && persistedTerminationPosition == null
                && handle != null && handle.getId() == ledgerId;
    }

    private boolean hasLedgerRetentionExpired(long retentionTimeMs, long ledgerTimestamp) {
        return retentionTimeMs >= 0 && clock.millis() - ledgerTimestamp > retentionTimeMs;
    }

    private boolean isLedgerRetentionOverSizeQuota(long retentionSizeInMB, long totalSizeOfML, long sizeToDelete) {
        // Handle the -1 size limit as "infinite" size quota
        return retentionSizeInMB >= 0 && totalSizeOfML - sizeToDelete >= retentionSizeInMB * MegaByte;
    }

    boolean isOffloadedNeedsDelete(OffloadContext offload, Optional<OffloadPolicies> offloadPolicies) {
        long elapsedMs = clock.millis() - offload.getTimestamp();
        return offloadPolicies.filter(policies -> offload.isComplete() && !offload.isBookkeeperDeleted()
                && policies.getManagedLedgerOffloadDeletionLagInMillis() != null
                && policies.getManagedLedgerOffloadDeletionLagInMillis() >= 0
                && elapsedMs > policies.getManagedLedgerOffloadDeletionLagInMillis()).isPresent();
    }

    /**
     * Checks whether there are ledger that have been fully consumed and deletes them.
     *
     * @throws Exception
     */
    void internalTrimConsumedLedgers(CompletableFuture<?> promise) {
        internalTrimLedgers(false, promise);
    }

    private Optional<OffloadPolicies> getOffloadPoliciesIfAppendable() {
        LedgerOffloader ledgerOffloader = config.getLedgerOffloader();
        if (ledgerOffloader == null || !ledgerOffloader.isAppendable()) {
            return Optional.empty();
        }
        OffloadPolicies offloadPolicies = ledgerOffloader.getOffloadPolicies();
        return Optional.ofNullable(offloadPolicies);
    }

    @VisibleForTesting
    synchronized List<Long> internalEvictOffloadedLedgers() {
        long inactiveOffloadedLedgerEvictionTimeMs = config.getInactiveOffloadedLedgerEvictionTimeMs();
        if (inactiveOffloadedLedgerEvictionTimeMs <= 0) {
            return Collections.emptyList();
        }

        long now = clock.millis();
        long minimumEvictionIntervalMs = inactiveOffloadedLedgerEvictionTimeMs / MINIMUM_EVICTION_INTERVAL_DIVIDER;
        if (now - lastEvictOffloadedLedgers < minimumEvictionIntervalMs) {
            // skip eviction if we have done it recently
            return Collections.emptyList();
        }

        try {
            List<Long> ledgersToRelease = new ArrayList<>();

            ledgerCache.forEach((ledgerId, ledger) -> {
                if (ledger.isDone() && !ledger.isCompletedExceptionally()) {
                    ReadHandle readHandle = ledger.join();
                    if (readHandle instanceof OffloadedLedgerHandle offloadedLedgerHandle) {
                        int pendingRead = offloadedLedgerHandle.getPendingRead();
                        long lastAccessTimestamp = offloadedLedgerHandle.lastAccessTimestamp();
                        if (lastAccessTimestamp >= 0 && pendingRead == 0) {
                            long delta = now - offloadedLedgerHandle.lastAccessTimestamp();
                            if (delta >= inactiveOffloadedLedgerEvictionTimeMs) {
                                log.info().attr("ledgerId", ledgerId)
                                        .attr("elapsedMs", delta)
                                        .log("Offloaded ledger can be released");
                                ledgersToRelease.add(ledgerId);
                            } else {
                                log.debug().attr("ledgerId", ledgerId)
                                        .attr("elapsedMs", delta)
                                        .log("Offloaded ledger cannot be released");
                            }
                        } else if (pendingRead < 0) {
                            log.error().attr("ledgerId", ledgerId)
                                .attr("pendingRead", pendingRead)
                                .log("Offloaded ledger went to a wrong state because its"
                                        + " pending read is a negative value. Please raise an"
                                        + " issue to https://github.com/apache/pulsar");
                        }
                    }
                }
            });
            for (Long ledgerId : ledgersToRelease) {
                invalidateReadHandle(ledgerId);
            }
            return ledgersToRelease;
        } finally {
            lastEvictOffloadedLedgers = now;
        }
    }

    void internalTrimLedgers(boolean isTruncate, CompletableFuture<?> promise) {

        internalEvictOffloadedLedgers();

        if (!factory.isMetadataServiceAvailable()) {
            // Defer trimming of ledger if we cannot connect to metadata service
            promise.completeExceptionally(new MetaStoreException("Metadata service is not available"));
            return;
        }

        // Ensure only one trimming operation is active
        if (!trimmerMutex.tryLock()) {
            scheduleDeferredTrimming(isTruncate, promise);
            return;
        }

        boolean nothingToTrim;
        try {
            nothingToTrim = !tryTrimLedgers(isTruncate, promise);
        } catch (Throwable t) {
            trimmerMutex.unlock();
            promise.completeExceptionally(t);
            return;
        }
        if (nothingToTrim) {
            promise.complete(null);
        }
    }

    /**
     * Attempts to trim after the caller has acquired the trimmer mutex. If this method throws, the caller
     * releases it. Once both mutexes are held, either an empty refreshed candidate list or the first completion
     * of the metadata update (including any read-back) releases them.
     *
     * @return true if a retry or metadata callback will complete the promise, false if there is nothing to trim
     */
    private boolean tryTrimLedgers(boolean isTruncate, CompletableFuture<?> promise) throws ManagedLedgerException {
        List<LedgerInfo> ledgersToDelete = new ArrayList<>();
        List<LedgerInfo> offloadedLedgersToDelete = new ArrayList<>();
        Optional<OffloadPolicies> optionalOffloadPolicies = getOffloadPoliciesIfAppendable();
        final CompletableFuture<Stat> trimResult;
        final CompletableFuture<Void> currentInFlightTrim;
        synchronized (this) {
            log.debug().attr("ledgers", ledgers.keySet())
                    .attr("totalSize", TOTAL_SIZE_UPDATER.get(this))
                    .log("Start TrimConsumedLedgers");
            State currentState = STATE_UPDATER.get(this);
            if (currentState == State.Closed) {
                log.debug("Ignoring trimming request since the managed ledger was already closed");
                throw new ManagedLedgerAlreadyClosedException("Can't trim closed ledger");
            }
            // Allow for FencedForDeletion
            if (currentState == State.Fenced) {
                log.debug("Ignoring trimming request since the managed ledger was already fenced");
                throw new ManagedLedgerFencedException("Can't trim fenced ledger");
            }
            // The slowest position below only covers the cursors in the container: a cursor that is still being
            // recovered (or created) isn't there yet, and its mark-delete position may be in any ledger
            if (!uninitializedCursors.isEmpty()) {
                log.debug().attr("cursors", uninitializedCursors.keySet())
                        .log("Deferring trimming until the cursors are initialized");
                scheduleDeferredTrimming(isTruncate, promise);
                trimmerMutex.unlock();
                return true;
            }
            if (!failedLazyRecoveryCursors.isEmpty()) {
                log.debug().attr("cursors", failedLazyRecoveryCursors)
                        .log("Ignoring trimming request since cursors failed to recover");
                throw new ManagedLedgerException(
                        "Can't trim ledger until cursors are recovered: " + failedLazyRecoveryCursors);
            }

            // A terminated managed ledger has no current ledger once its final ledger was deleted from BookKeeper,
            // and that final ledger is then kept like a current one
            final long currentLedgerId = currentLedger != null ? currentLedger.getId()
                    : ledgers.isEmpty() ? -1 : ledgers.lastKey();
            long slowestReaderLedgerId = -1;
            final LazyLoadableValue<Long> slowestNonDurationLedgerId =
                    new LazyLoadableValue<>(() -> getTheSlowestNonDurationReadPosition().getLedgerId());
            final long retentionSizeInMB = config.getRetentionSizeInMB();
            final long retentionTimeMs = config.getRetentionTimeMillis();
            final long totalSizeOfML = TOTAL_SIZE_UPDATER.get(this);
            if (!cursors.hasDurableCursors()) {
                // At this point the lastLedger will be pointing to the
                // ledger that has just been closed, therefore the +1 to
                // include lastLedger in the trimming.
                slowestReaderLedgerId = currentLedgerId + 1;
            } else {
                Position slowestReaderPosition = cursors.getSlowestCursorPosition();
                if (slowestReaderPosition != null) {
                    // The slowest reader position is the mark delete position.
                    // If the slowest reader position point the last entry in the ledger x,
                    // the slowestReaderLedgerId should be x + 1 and the ledger x could be deleted.
                    LedgerInfo ledgerInfo = ledgers.get(slowestReaderPosition.getLedgerId());
                    if (ledgerInfo != null && ledgerInfo.getLedgerId() != currentLedgerId
                            && ledgerInfo.getEntries() == slowestReaderPosition.getEntryId() + 1) {
                        slowestReaderLedgerId = slowestReaderPosition.getLedgerId() + 1;
                    } else {
                        slowestReaderLedgerId = slowestReaderPosition.getLedgerId();
                    }
                } else {
                    throw new ManagedLedgerException("Couldn't find reader position");
                }
            }

            log.debug().attr("slowestReaderLedgerId", slowestReaderLedgerId).log("Slowest consumer ledger id");

            long totalSizeToDelete = 0;
            // skip ledger if retention constraint met
            Iterator<LedgerInfo> ledgerInfoIterator =
                    ledgers.headMap(slowestReaderLedgerId, false).values().iterator();
            while (ledgerInfoIterator.hasNext()){
                LedgerInfo ls = ledgerInfoIterator.next();
                // currentLedger can not be deleted
                if (ls.getLedgerId() == currentLedgerId) {
                    log.debug().attr("ledgerId", ls.getLedgerId())
                        .log("Ledger skipped for deletion as it is currently being written to");
                    break;
                }
                // if truncate, all ledgers besides currentLedger are going to be deleted
                if (isTruncate) {
                    log.debug().attr("ledgerId", ls.getLedgerId())
                            .attr("timestamp", ls.getTimestamp()).log("Ledger will be truncated");
                    ledgersToDelete.add(ls);
                    continue;
                }

                totalSizeToDelete += ls.getSize();
                boolean overRetentionQuota = isLedgerRetentionOverSizeQuota(retentionSizeInMB, totalSizeOfML,
                        totalSizeToDelete);
                boolean expired = hasLedgerRetentionExpired(retentionTimeMs, ls.getTimestamp());
                log.debug().attr("ledgerId", ls.getLedgerId())
                        .attr("ageSeconds", (clock.millis() - ls.getTimestamp()) / 1000.0)
                        .attr("expired", expired)
                        .attr("overQuota", overRetentionQuota)
                        .attr("currentLedgerId", currentLedgerId)
                        .log("Checking ledger");

                if (expired || overRetentionQuota) {
                    log.debug().attr("ledgerId", ls.getLedgerId())
                            .attr("expired", expired)
                            .attr("timestamp", ls.getTimestamp())
                            .attr("overRetentionQuota", overRetentionQuota)
                            .attr("size", ls.getSize())
                            .log("Ledger has expired or over quota");
                    ledgersToDelete.add(ls);
                } else {
                    // once retention constraint has been met, skip check
                    log.debug().attr("ledgerId", ls.getLedgerId())
                            .log("Ledger not deleted. Neither expired nor over-quota");
                    releaseReadHandleIfNoLongerRead(ls.getLedgerId(), slowestNonDurationLedgerId.getValue());
                    break;
                }
            }

            while (ledgerInfoIterator.hasNext()) {
                LedgerInfo ls = ledgerInfoIterator.next();
                if (!releaseReadHandleIfNoLongerRead(ls.getLedgerId(), slowestNonDurationLedgerId.getValue())) {
                    break;
                }
            }

            Long offloadDeletionLag = optionalOffloadPolicies.isPresent()
                    ? optionalOffloadPolicies.get().getManagedLedgerOffloadDeletionLagInMillis() : null;
            if (offloadDeletionLag != null && offloadDeletionLag >= 0) {
                // Ordinary deletion candidates form a prefix of the ordered ledger map. Only scan the remaining
                // ledgers for offloaded BookKeeper copies, avoiding a membership lookup for every candidate.
                Collection<LedgerInfo> remainingLedgers = ledgersToDelete.isEmpty() ? ledgers.values()
                        : ledgers.tailMap(ledgersToDelete.get(ledgersToDelete.size() - 1).getLedgerId(), false)
                                .values();
                // Keep the current write ledger available for BookKeeper recovery until termination is durable.
                long protectedLedgerId = persistedTerminationPosition == null ? currentLedgerId : -1;
                for (LedgerInfo ls : remainingLedgers) {
                    if (ls.getLedgerId() != protectedLedgerId
                            && isOffloadedNeedsDelete(ls.getOffloadContext(), optionalOffloadPolicies)) {
                        log.debug().attr("ledgerId", ls.getLedgerId())
                                .log("Ledger has been offloaded, bookkeeper ledger needs to be deleted");
                        offloadedLedgersToDelete.add(ls);
                    }
                }
            }

            if (ledgersToDelete.isEmpty() && offloadedLedgersToDelete.isEmpty()) {
                trimmerMutex.unlock();
                return false;
            }

            // The first callback owns the outcome even if read-back is pending and submission then throws.
            AtomicBoolean callbackCompleted = new AtomicBoolean();
            AtomicBoolean readBackFailed = new AtomicBoolean();
            CompletableFuture<Stat> update = new CompletableFuture<>();
            if (currentState == State.CreatingLedger // Give up now and schedule a new trimming
                    || !metadataMutex.tryLock()) { // Avoid deadlocks with other operations updating the ledgers list
                scheduleDeferredTrimming(isTruncate, promise);
                trimmerMutex.unlock();
                return true;
            }

            final Position previousLastTrimmedPosition = lastTrimmedPosition;
            CompletableFuture<Void> trimFinished = null;
            try {
                // A metadata update may have replaced a candidate while we were selecting ledgers.
                ledgersToDelete.replaceAll(ls -> ledgers.get(ls.getLedgerId()));
                offloadedLedgersToDelete.replaceAll(ls -> ledgers.get(ls.getLedgerId()));
                // A shadow's source ledger open callback may have removed a candidate.
                ledgersToDelete.removeIf(Objects::isNull);
                offloadedLedgersToDelete.removeIf(Objects::isNull);
                if (ledgersToDelete.isEmpty() && offloadedLedgersToDelete.isEmpty()) {
                    metadataMutex.unlock();
                    trimmerMutex.unlock();
                    return false;
                }
                advanceCursorsIfNecessary(ledgersToDelete);
                doDeleteLedgers(ledgersToDelete);
                if (!ledgersToDelete.isEmpty()) {
                    trimFinished = new CompletableFuture<>();
                    inFlightTrim = trimFinished;
                }

                for (LedgerInfo ls : offloadedLedgersToDelete) {
                    LedgerInfo newInfo = new LedgerInfo();
                    newInfo.copyFrom(ls);
                    newInfo.setOffloadContext().setBookkeeperDeleted(true);
                    String driverName = OffloadUtils.getOffloadDriverName(ls,
                            config.getLedgerOffloader().getOffloadDriverName());
                    Map<String, String> driverMetadata = OffloadUtils.getOffloadDriverMetadata(ls,
                            config.getLedgerOffloader().getOffloadDriverMetadata());
                    OffloadUtils.setOffloadDriverMetadata(newInfo, driverName, driverMetadata);
                    ledgers.put(ls.getLedgerId(), newInfo);
                }

                final ManagedLedgerInfo trimmedInfo = getManagedLedgerInfo();
                trimmedInfo.setPublication(UUID.randomUUID().toString());
                final Stat expectedStat = ledgersStat;
                final MetaStoreCallback<Void> callback = new MetaStoreCallback<Void>() {
                    @Override
                    public void operationComplete(Void result, Stat stat) {
                        if (callbackCompleted.compareAndSet(false, true)) {
                            update.complete(stat);
                        }
                    }

                    @Override
                    public void operationFailed(MetaStoreException e) {
                        if (!callbackCompleted.compareAndSet(false, true)) {
                            return;
                        }
                        log.warn().exception(e).log("Failed to update the list of ledgers after trimming");
                        resolveTrimUpdateFailure(e, trimmedInfo, expectedStat, update, readBackFailed);
                    }
                };

                log.debug("Updating of ledgers list after trimming");
                store.asyncUpdateLedgerIds(name, trimmedInfo, expectedStat, callback);
            } catch (Throwable t) {
                if (callbackCompleted.compareAndSet(false, true)) {
                    update.completeExceptionally(t);
                }
            }

            currentInFlightTrim = trimFinished;
            // Restore before releasing either mutex. A shadow's source may already have deleted these ledgers.
            trimResult = update.whenComplete((stat, error) -> {
                synchronized (this) {
                    try {
                        // An unverified trim may have committed. Only deletion can restore it without exposing
                        // trimmed entries to readers.
                        if (error != null && (!readBackFailed.get() || currentState == State.FencedForDeletion)) {
                            restoreLedgersAfterFailedTrim(ledgersToDelete, offloadedLedgersToDelete,
                                    previousLastTrimmedPosition);
                        }
                    } finally {
                        if (currentInFlightTrim != null && inFlightTrim == currentInFlightTrim) {
                            inFlightTrim = null;
                        }
                    }
                }
            });
        }

        // Release the locks and notify the caller outside the monitor, even for inline completion.
        trimResult.whenComplete((stat, error) -> {
            try {
                if (error != null) {
                    handleBadVersion(FutureUtil.unwrapCompletionException(error));
                    return;
                }
                ledgersStat = stat;
                log.info().attr("ledgerCount", ledgers.size())
                        .attr("totalSize", TOTAL_SIZE_UPDATER.get(this))
                        .log("End TrimConsumedLedgers");
            } finally {
                metadataMutex.unlock();
                trimmerMutex.unlock();
            }
            for (LedgerInfo ls : ledgersToDelete) {
                log.info().attr("ledgerId", ls.getLedgerId()).attr("size", ls.getSize()).log("Removing ledger");
                asyncDeleteLedger(ls.getLedgerId(), ls);
            }
            for (LedgerInfo ls : offloadedLedgersToDelete) {
                log.info().attr("ledgerId", ls.getLedgerId())
                        .attr("size", ls.getSize())
                        .log("Deleting offloaded ledger from bookkeeper");
                invalidateReadHandle(ls.getLedgerId());
                asyncDeleteLedgerFromBookKeeper(ls.getLedgerId()).thenAccept(__ -> {
                    log.info().attr("ledgerId", ls.getLedgerId())
                            .attr("size", ls.getSize())
                            .log("Deleted and invalidated offloaded ledger from bookkeeper");
                }).exceptionally(ex -> {
                    log.error().attr("ledgerId", ls.getLedgerId())
                            .attr("size", ls.getSize()).exception(ex)
                            .log("Failed to delete offloaded ledger from bookkeeper");
                    return null;
                });
            }
        }).whenComplete((stat, error) -> {
            if (currentInFlightTrim != null) {
                currentInFlightTrim.complete(null);
            }
            if (error == null) {
                promise.complete(null);
            } else {
                Throwable cause = FutureUtil.unwrapCompletionException(error);
                log.warn().exception(cause).log("Failed to trim ledgers");
                promise.completeExceptionally(cause);
            }
        });
        return true;
    }

    /**
     * Restore entries before releasing the metadata and trimmer mutexes. The caller must hold the managed
     * ledger monitor.
     */
    private void restoreLedgersAfterFailedTrim(List<LedgerInfo> ledgersToDelete,
                                               List<LedgerInfo> offloadedLedgersToDelete,
                                               Position previousLastTrimmedPosition) {
        if (!ownsLedgerData()) {
            return;
        }
        for (LedgerInfo ls : ledgersToDelete) {
            if (ledgers.putIfAbsent(ls.getLedgerId(), ls) == null) {
                NUMBER_OF_ENTRIES_UPDATER.addAndGet(this, ls.getEntries());
                TOTAL_SIZE_UPDATER.addAndGet(this, ls.getSize());
            }
        }
        for (LedgerInfo ls : offloadedLedgersToDelete) {
            ledgers.put(ls.getLedgerId(), ls);
        }
        lastTrimmedPosition = previousLastTrimmedPosition;
    }

    private void resolveTrimUpdateFailure(MetaStoreException failure, ManagedLedgerInfo attemptedInfo,
                                          Stat expectedStat, CompletableFuture<Stat> update,
                                          AtomicBoolean readBackFailed) {
        // The initial read and its one retry share a deadline while both trim mutexes are held.
        CompletableFuture<Stat> confirmation = new CompletableFuture<>();
        confirmation.whenComplete((stat, error) -> {
            if (stat != null) {
                log.info().attr("version", stat.getVersion())
                        .log("Trim metadata update was committed before its failure was reported");
                update.complete(stat);
                return;
            }
            if (error != null) {
                readBackFailed.set(true);
                log.debug().exceptionMessage(error).log("Could not verify a failed trim update");
            }
            update.completeExceptionally(failure);
        });
        try {
            Duration timeout = Duration.ofSeconds(config.getMetadataOperationsTimeoutSeconds());
            FutureUtil.addTimeoutHandling(confirmation, timeout, scheduledExecutor,
                    () -> new TimeoutException("Timed out verifying trim metadata"));
            readTrimUpdate(attemptedInfo, expectedStat, confirmation, true);
        } catch (Throwable t) {
            confirmation.completeExceptionally(t);
        }
    }

    private void readTrimUpdate(ManagedLedgerInfo attemptedInfo, Stat expectedStat,
                                CompletableFuture<Stat> confirmation, boolean retry) {
        if (confirmation.isDone()) {
            return;
        }
        try {
            store.getManagedLedgerInfo(name, false, new MetaStoreCallback<>() {
                @Override
                public void operationComplete(ManagedLedgerInfo storedInfo, Stat storedStat) {
                    boolean committed = isTrimUpdateCommitted(attemptedInfo, expectedStat, storedInfo, storedStat);
                    confirmation.complete(committed ? storedStat : null);
                }

                @Override
                public void operationFailed(MetaStoreException readError) {
                    if (!retry) {
                        confirmation.completeExceptionally(readError);
                        return;
                    }
                    try {
                        scheduledExecutor.schedule(() -> readTrimUpdate(attemptedInfo, expectedStat,
                                confirmation, false), 100, TimeUnit.MILLISECONDS);
                    } catch (RejectedExecutionException e) {
                        confirmation.completeExceptionally(e);
                    }
                }
            });
        } catch (Throwable t) {
            confirmation.completeExceptionally(t);
        }
    }

    private static boolean isTrimUpdateCommitted(ManagedLedgerInfo attemptedInfo, Stat expectedStat,
                                                  ManagedLedgerInfo storedInfo, Stat storedStat) {
        if (expectedStat == null || storedStat == null || storedInfo == null) {
            return false;
        }
        if (!attemptedInfo.getPublication().equals(storedInfo.getPublication())) {
            return false;
        }
        if (storedStat.getVersion() != expectedStat.getVersion() + 1) {
            return false;
        }
        return expectedStat.getCreationTimestamp() <= 0
                || storedStat.getCreationTimestamp() == expectedStat.getCreationTimestamp();
    }

    @Override
    public void rolloverCursorsInBackground() {
        if (cursors.hasDurableCursors()) {
            executor.execute(() -> {
                cursors.forEach(ManagedCursor::periodicRollover);
            });
        }
    }

    /**
     * @param ledgerId the ledger handle which maybe will be released.
     * @return if the ledger handle was released.
     */
    private boolean releaseReadHandleIfNoLongerRead(long ledgerId, long slowestNonDurationLedgerId) {
        if (ledgerId < slowestNonDurationLedgerId) {
            log.debug().attr("ledgerId", ledgerId)
                    .log("Ledger no longer needs to be read, close the cached readHandle");
            invalidateReadHandle(ledgerId);
            return true;
        }
        return false;
    }

    protected void doDeleteLedgers(List<LedgerInfo> ledgersToDelete) {
        Position currentLastConfirmedEntry = lastConfirmedEntry;
        // Update metadata
        for (LedgerInfo ls : ledgersToDelete) {
            if (currentLastConfirmedEntry != null && ls.getLedgerId() == currentLastConfirmedEntry.getLedgerId()) {
                // this info is relevant because the lastMessageId won't be available anymore
                log.info().attr("ledgerId", ls.getLedgerId())
                        .attr("lastConfirmedEntry", currentLastConfirmedEntry)
                        .log("Ledger contains the current last confirmed entry, and it is going to be deleted");
            }

            invalidateReadHandle(ls.getLedgerId());

            // Publish the boundary before readers can observe the next ledger as the first retained one.
            if (!ownsLedgerData()) {
                // The source may have trimmed the ledger before the shadow observed its final entry count.
                lastTrimmedPosition = PositionFactory.create(ls.getLedgerId(), Long.MAX_VALUE);
            } else if (ls.getEntries() > 0) {
                lastTrimmedPosition = PositionFactory.create(ls.getLedgerId(), ls.getEntries() - 1);
            }
            ledgers.remove(ls.getLedgerId());
            NUMBER_OF_ENTRIES_UPDATER.addAndGet(this, -ls.getEntries());
            TOTAL_SIZE_UPDATER.addAndGet(this, -ls.getSize());

            try {
                executor.execute(() -> {
                    entryCache.invalidateAllEntries(ls.getLedgerId());
                });
            } catch (RejectedExecutionException e) {
                // The ledger is already removed from memory: the trim must still submit the metadata update that
                // releases the mutexes and deletes the ledger, so invalidate the cache on this thread instead.
                log.warn().attr("ledgerId", ls.getLedgerId()).exceptionMessage(e)
                        .log("Cache invalidation rejected by the executor, invalidating inline");
                entryCache.invalidateAllEntries(ls.getLedgerId());
            }
        }
    }

    /**
     * Non-durable cursors have to be moved forward when data is trimmed since they are not retain that data.
     * This is to make sure that the `consumedEntries` counter is correctly updated with the number of skipped
     * entries and the stats are reported correctly.
     */
    @VisibleForTesting
    void advanceCursorsIfNecessary(List<LedgerInfo> ledgersToDelete) throws LedgerNotExistException {
        if (ledgersToDelete.isEmpty()) {
            return;
        }

        // Just ack messages like a consumer. Normally, consumers will not confirm a position that does not exist, so
        // find the latest existing position to ack.
        Position highestPositionToDelete = calculateLastEntryInLedgerList(ledgersToDelete);
        if (highestPositionToDelete == null) {
            log.warn().attr("ledgers", ledgersToDelete)
                    .log("The ledgers to be trim are all empty,"
                            + " skip to advance non-durable cursors");
            return;
        }
        cursors.forEach(cursor -> {
            // move the mark delete position to the highestPositionToDelete only if it is smaller than the add confirmed
            // to prevent the edge case where the cursor is caught up to the latest and highestPositionToDelete may be
            // larger than the last add confirmed
            if (highestPositionToDelete.compareTo(cursor.getMarkDeletedPosition()) > 0
                    && highestPositionToDelete.compareTo(cursor.getManagedLedger()
                    .getLastConfirmedEntry()) <= 0 && !(!cursor.isDurable() && cursor instanceof NonDurableCursorImpl
                    && ((NonDurableCursorImpl) cursor).isReadCompacted())) {
                cursor.asyncMarkDelete(highestPositionToDelete, null, new MarkDeleteCallback() {
                    @Override
                    public void markDeleteComplete(Object ctx) {
                    }

                    @Override
                    public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                        log.warn().exceptionMessage(exception).log("Failed to mark delete while trimming data ledgers");
                    }
                }, null);
            }
        });
    }

    /**
     * @return null if all ledgers is empty.
     */
    private Position calculateLastEntryInLedgerList(List<LedgerInfo> ledgersToDelete) {
        for (int i = ledgersToDelete.size() - 1; i >= 0; i--) {
            LedgerInfo ledgerInfo = ledgersToDelete.get(i);
            if (ledgerInfo != null && ledgerInfo.hasEntries() && ledgerInfo.getEntries() > 0) {
                return PositionFactory.create(ledgerInfo.getLedgerId(), ledgerInfo.getEntries() - 1);
            }
        }
        return null;
    }

    /**
     * Delete this ManagedLedger completely from the system.
     *
     * @throws Exception
     */
    @Override
    public void delete() throws InterruptedException, ManagedLedgerException {
        final CountDownLatch counter = new CountDownLatch(1);
        final AtomicReference<ManagedLedgerException> exception = new AtomicReference<>();

        asyncDelete(new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                counter.countDown();
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException e, Object ctx) {
                exception.set(e);
                counter.countDown();
            }

        }, null);

        if (!counter.await(AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during managed ledger delete operation");
        }

        if (exception.get() != null) {
            log.error().exception(exception.get()).log("Error deleting managed ledger");
            throw exception.get();
        }
    }

    @Override
    public void asyncDelete(final DeleteLedgerCallback callback, final Object ctx) {

        // Delete the managed ledger without closing, since we are not interested in gracefully closing cursors and
        // ledgers
        setFencedForDeletion();
        cancelScheduledTasks();

        // Truncate to ensure the offloaded data is not orphaned.
        // Also ensures the BK ledgers are deleted and not just scheduled for deletion
        CompletableFuture<Void> truncateFuture = asyncTruncate(true);
        truncateFuture.whenComplete((ignore, exc) -> {
            if (exc != null) {
                log.error().exception(exc).log("Error truncating ledger for deletion");
                callback.deleteLedgerFailed(ManagedLedgerException.getManagedLedgerException(
                        FutureUtil.unwrapCompletionException(exc)), ctx);
            } else {
                asyncDeleteInternal(callback, ctx);
            }
        });

    }

    private void asyncDeleteInternal(final DeleteLedgerCallback callback, final Object ctx) {

        List<ManagedCursor> cursors = Lists.newArrayList(this.cursors);
        if (cursors.isEmpty()) {
            // No cursors to delete, proceed with next step
            deleteAllLedgers(callback, ctx);
            return;
        }

        AtomicReference<ManagedLedgerException> cursorDeleteException = new AtomicReference<>();
        AtomicInteger cursorsToDelete = new AtomicInteger(cursors.size());
        for (ManagedCursor cursor : cursors) {
            asyncDeleteCursor(cursor.getName(), new DeleteCursorCallback() {
                @Override
                public void deleteCursorComplete(Object ctx) {
                    if (cursorsToDelete.decrementAndGet() == 0) {
                        if (cursorDeleteException.get() != null) {
                            // Some cursor failed to delete
                            callback.deleteLedgerFailed(cursorDeleteException.get(), ctx);
                            return;
                        }

                        // All cursors deleted, continue with deleting all ledgers
                        deleteAllLedgers(callback, ctx);
                    }
                }

                @Override
                public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                    if (exception instanceof CursorNotFoundException) {
                        // This could happen if a cursor is getting deleted while we are deleting the topic
                        // Treating this as a "success" case, since the cursor is gone in any case.
                        deleteCursorComplete(ctx);
                        return;
                    }

                    log.warn().attr("cursor", cursor).exception(exception).log("Failed to delete cursor");
                    cursorDeleteException.compareAndSet(null, exception);
                    if (cursorsToDelete.decrementAndGet() == 0) {
                        // Trigger callback only once
                        callback.deleteLedgerFailed(exception, ctx);
                    }
                }
            }, ctx);
        }
    }

    private CompletableFuture<Void> asyncDeleteLedgerFromBookKeeper(long ledgerId) {
        return asyncDeleteLedger(ledgerId, DEFAULT_LEDGER_DELETE_RETRIES);
    }

    /**
     * Returns whether the BookKeeper ledgers and offloaded ledger data listed by this managed ledger belong to it.
     * When this returns false, trimming or deleting this managed ledger only updates its own metadata and never
     * deletes the underlying ledger data, and offloading is not performed.
     *
     * <p>A managed ledger that is configured with a shadow source, or whose stored properties contain the shadow
     * source property, lists ledgers of another managed ledger and does not own them.
     */
    protected boolean ownsLedgerData() {
        return config.getShadowSource() == null
                && !propertiesMap.containsKey(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY);
    }

    private void asyncDeleteLedger(long ledgerId, LedgerInfo info) {
        if (!ownsLedgerData()) {
            log.debug().attr("ledgerId", ledgerId).log("Skipping deletion of ledger not owned by this managed ledger");
            return;
        }
        if (!info.getOffloadContext().isBookkeeperDeleted()) {
            // only delete if it hasn't been previously deleted for offload
            asyncDeleteLedger(ledgerId, DEFAULT_LEDGER_DELETE_RETRIES);
        }

        if (info.getOffloadContext().hasUidMsb()) {
            UUID uuid = new UUID(info.getOffloadContext().getUidMsb(), info.getOffloadContext().getUidLsb());
            OffloadUtils.cleanupOffloaded(ledgerId, uuid, config,
                    OffloadUtils.getOffloadDriverMetadata(info, config.getLedgerOffloader().getOffloadDriverMetadata()),
                    "Trimming", name, scheduledExecutor);
        }
    }

    @VisibleForTesting
    CompletableFuture<Void> asyncDeleteLedger(long ledgerId, long retry) {
        if (!ownsLedgerData()) {
            log.debug().attr("ledgerId", ledgerId).log("Skipping deletion of ledger not owned by this managed ledger");
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        asyncDeleteLedgerWithRetry(future, ledgerId, retry);
        return future;
    }

    /**
     * Deletes a ledger without checking {@link #ownsLedgerData()}. The caller must make sure that the ledger doesn't
     * belong to another managed ledger.
     */
    private void asyncDeleteLedgerWithRetry(CompletableFuture<Void> future, long ledgerId, long retry) {
        asyncDeleteOwnedLedgerWithConcurrencyLimit(ledgerId, (rc, ctx) -> {
            if (isNoSuchLedgerExistsException(rc)) {
                log.warn().attr("ledgerId", ledgerId).log("Ledger was already deleted");
                future.complete(null);
            } else if (rc != BKException.Code.OK) {
                log.error().attr("ledgerId", ledgerId)
                        .attr("rc", BKException.getMessage(rc)).log("Error deleting ledger");
                if (retry <= 1) {
                    // The latest once of retry has failed
                    log.warn().attr("ledgerId", ledgerId).attr("rc", rc).log("Failed to delete ledger after retries");
                    future.completeExceptionally(BKException.create(rc));
                    return;
                }
                try {
                    scheduledExecutor.schedule(() -> asyncDeleteLedgerWithRetry(future, ledgerId, retry - 1),
                            DEFAULT_LEDGER_DELETE_BACKOFF_TIME_SEC, TimeUnit.SECONDS);
                } catch (RejectedExecutionException e) {
                    future.completeExceptionally(e);
                }
            } else {
                log.debug().attr("ledgerId", ledgerId).log("Deleted ledger");
                future.complete(null);
            }
        }, null);
    }

    /**
     * Delete a ledger asynchronously, applying a concurrency limit if configured. Reports success without deleting the
     * ledger if this managed ledger doesn't own the ledgers it lists.
     * @param ledgerId
     * @param cb
     * @param ctx
     */
    private void asyncDeleteLedgerWithConcurrencyLimit(long ledgerId,
                                                       org.apache.bookkeeper.client.AsyncCallback.DeleteCallback cb,
                                                       Object ctx) {
        if (!ownsLedgerData()) {
            log.debug().attr("ledgerId", ledgerId).log("Skipping deletion of ledger not owned by this managed ledger");
            cb.deleteComplete(BKException.Code.OK, ctx);
            return;
        }
        asyncDeleteOwnedLedgerWithConcurrencyLimit(ledgerId, cb, ctx);
    }

    private void asyncDeleteOwnedLedgerWithConcurrencyLimit(long ledgerId, AsyncCallback.DeleteCallback cb,
                                                            Object ctx) {
        if (deleteLedgerSemaphore != null) {
            AsyncCallback.DeleteCallback cbWrapper = (rc, ctx1) -> {
                deleteLedgerSemaphore.release();
                cb.deleteComplete(rc, ctx1);
            };
            try {
                // A CleanupTask, so that an executor shut down with shutdownNow() (see ExecutorProvider) runs it
                // after the executor has terminated instead of discarding it with its callback never invoked.
                deleteLedgerExecutor.execute((CleanupTask) () -> {
                    if (deleteLedgerExecutor.isTerminated()) {
                        // The task was queued when the executor was shut down. No permit was acquired.
                        log.warn().attr("ledgerId", ledgerId)
                                .log("The ledger deletion executor was shut down before deleting the ledger");
                        cb.deleteComplete(BKException.Code.ClientClosedException, ctx);
                        return;
                    }
                    try {
                        deleteLedgerSemaphore.acquire();
                        bookKeeper.asyncDeleteLedger(ledgerId, cbWrapper, ctx);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        log.error().attr("ledgerId", ledgerId).log("Interrupted while waiting to delete ledger");
                        // No permit was acquired, so report to the caller directly instead of through cbWrapper.
                        cb.deleteComplete(BKException.Code.ClientClosedException, ctx);
                    }
                });
            } catch (RejectedExecutionException e) {
                // The executor has been shut down. The permit was not acquired, so report the failure to the
                // caller directly instead of leaving it waiting for a callback that would never be invoked.
                log.warn().attr("ledgerId", ledgerId).exception(e)
                        .log("The ledger deletion executor rejected the deletion of the ledger");
                cb.deleteComplete(BKException.Code.ClientClosedException, ctx);
            }
        } else {
            bookKeeper.asyncDeleteLedger(ledgerId, cb, ctx);
        }
    }

    @VisibleForTesting
    @SuppressWarnings({"checkstyle:fallthrough", "fallthrough"})
    void deleteAllLedgers(DeleteLedgerCallback callback, Object ctx) {
        List<LedgerInfo> ledgers = Lists.newArrayList(ManagedLedgerImpl.this.ledgers.values());
        AtomicInteger ledgersToDelete = new AtomicInteger(ledgers.size());
        AtomicBoolean failureReported = new AtomicBoolean();
        if (ledgers.isEmpty()) {
            // No ledgers to delete, proceed with deleting metadata
            deleteMetadata(callback, ctx);
            return;
        }

        for (LedgerInfo ls : ledgers) {
            log.debug().attr("ledger", ls).log("Deleting ledger");
            asyncDeleteLedgerWithConcurrencyLimit(ls.getLedgerId(), (rc, ctx1) -> {
                switch (rc) {
                case Code.NoSuchLedgerExistsException:
                case Code.NoSuchLedgerExistsOnMetadataServerException:
                    log.warn().attr("ledgerId", ls.getLedgerId()).log("Ledger not found when deleting it");
                    // falls through

                case BKException.Code.OK:
                    if (ledgersToDelete.decrementAndGet() == 0) {
                        // All ledgers deleted, now remove ML metadata
                        deleteMetadata(callback, ctx);
                    }
                    break;

                default:
                    // Handle error
                    log.warn().attr("ledgerId", ls.getLedgerId())
                            .attr("rc", BKException.getMessage(rc) + " code " + rc).log("Failed to delete ledger");
                    // The failed ledger never decrements ledgersToDelete, so the counter can't reach 0 and the
                    // metadata is not deleted after a failure. Trigger the callback only once.
                    if (failureReported.compareAndSet(false, true)) {
                        callback.deleteLedgerFailed(createManagedLedgerException(rc), ctx);
                    }
                }
            }, null);
        }
    }

    private void deleteMetadata(DeleteLedgerCallback callback, Object ctx) {
        // Wait for any metadata update in progress so that ledgersStat is the version currently stored when the
        // conditional delete is issued. A metadata update from another owner still makes the delete fail.
        if (!metadataMutex.tryLock()) {
            try {
                scheduledExecutor.schedule(() -> deleteMetadata(callback, ctx), 100, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                callback.deleteLedgerFailed(new ManagedLedgerException(e), ctx);
            }
            return;
        }
        Stat stat = ledgersStat;
        AtomicBoolean completed = new AtomicBoolean();
        try {
            store.removeManagedLedger(name, stat, new MetaStoreCallback<Void>() {
                @Override
                public void operationComplete(Void result, Stat newStat) {
                    if (!completed.compareAndSet(false, true)) {
                        return;
                    }
                    metadataMutex.unlock();
                    log.info("Successfully deleted managed ledger");
                    factory.close(ManagedLedgerImpl.this);
                    callback.deleteLedgerComplete(ctx);
                }

                @Override
                public void operationFailed(MetaStoreException e) {
                    if (!completed.compareAndSet(false, true)) {
                        return;
                    }
                    metadataMutex.unlock();
                    log.warn().exception(e).log("Failed to delete managed ledger");
                    factory.close(ManagedLedgerImpl.this);
                    callback.deleteLedgerFailed(e, ctx);
                }
            });
        } catch (Throwable t) {
            if (completed.compareAndSet(false, true)) {
                metadataMutex.unlock();
                log.warn().exception(t).log("Failed to delete managed ledger");
                factory.close(ManagedLedgerImpl.this);
                callback.deleteLedgerFailed(t instanceof MetaStoreException e ? e : new MetaStoreException(t), ctx);
            }
        }
    }

    @Override
    public Position offloadPrefix(Position pos) throws InterruptedException, ManagedLedgerException {
        CompletableFuture<Position> promise = new CompletableFuture<>();

        asyncOffloadPrefix(pos, new OffloadCallback() {
            @Override
            public void offloadComplete(Position offloadedTo, Object ctx) {
                promise.complete(offloadedTo);
            }

            @Override
            public void offloadFailed(ManagedLedgerException e, Object ctx) {
                promise.completeExceptionally(e);
            }
        }, null);

        try {
            return promise.get(AsyncOperationTimeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException te) {
            throw new ManagedLedgerException("Timeout during managed ledger offload operation");
        } catch (ExecutionException e) {
            log.error().attr("position", pos).exception(e.getCause()).log("Error offloading");
            throw ManagedLedgerException.getManagedLedgerException(e.getCause());
        }
    }

    @Override
    public void asyncOffloadPrefix(Position pos, OffloadCallback callback, Object ctx) {
        if (!ownsLedgerData()) {
            callback.offloadFailed(new ManagedLedgerException(
                    "Offload is not supported for a managed ledger that does not own its ledgers"), ctx);
            return;
        }
        LedgerOffloader ledgerOffloader = config.getLedgerOffloader();
        if (ledgerOffloader != null && !ledgerOffloader.isAppendable()) {
            String msg = String.format("[%s] does not support offload", ledgerOffloader.getClass().getSimpleName());
            callback.offloadFailed(new ManagedLedgerException(msg), ctx);
            return;
        }
        Position requestOffloadTo = pos;
        if (!isValidPosition(requestOffloadTo)
                // Also consider the case where the last ledger is currently
                // empty. In this the passed position is not technically
                // "valid", per the above check, given that it's not written
                // yes, but it will be valid for the logic here
                && !(currentLedger != null && requestOffloadTo.getLedgerId() == currentLedger.getId()
                        && requestOffloadTo.getEntryId() == 0)) {
            log.warn().attr("position", pos)
                    .attr("lastConfirmedEntry", lastConfirmedEntry)
                    .log("Cannot start offload at position");
            callback.offloadFailed(new InvalidCursorPositionException("Invalid position for offload: " + pos), ctx);
            return;
        }

        Position firstUnoffloaded = null;
        CompletableFuture<Position> pendingTermination = null;

        Queue<LedgerInfo> ledgersToOffload = new ConcurrentLinkedQueue<>();
        synchronized (this) {
            log.info().attr("ledgers", ledgers.keySet())
                    .attr("totalSize", TOTAL_SIZE_UPDATER.get(this)).log("Start ledgersOffload");

            if (STATE_UPDATER.get(this) == State.Closed) {
                log.info("Ignoring offload request since the managed ledger was already closed");
                callback.offloadFailed(
                        new ManagedLedgerAlreadyClosedException("Can't offload closed managed ledger (" + name + ")"),
                        ctx);
                return;
            }

            if (ledgers.isEmpty()) {
                log.info("Tried to offload a managed ledger with no ledgers, giving up");
                callback.offloadFailed(new ManagedLedgerAlreadyClosedException(
                        "Can't offload managed ledger (" + name + ") with no ledgers"), ctx);
                return;
            }

            long current = ledgers.lastKey();
            LedgerInfo lastLedgerInfo = ledgers.get(current);
            Position terminatedPosition = persistedTerminationPosition;
            boolean canIncludeLastLedger = state == State.Terminated
                    && lastLedgerInfo != null && lastLedgerInfo.getEntries() > 0;
            if (canIncludeLastLedger && terminatedPosition == null && terminationPositionReady
                    && terminationFuture != null && !terminationFuture.isDone()
                    && requestOffloadTo.compareTo(lastConfirmedEntry) >= 0) {
                pendingTermination = terminationFuture;
            } else {
                boolean includeLastLedger = canIncludeLastLedger && terminatedPosition != null
                        && requestOffloadTo.compareTo(terminatedPosition) >= 0;
                firstUnoffloaded = includeLastLedger ? terminatedPosition.getNext()
                        : PositionFactory.create(current, 0);
                for (LedgerInfo ls : ledgers.headMap(current, includeLastLedger).values()) {
                    if (requestOffloadTo.getLedgerId() > ls.getLedgerId()
                            || (includeLastLedger && requestOffloadTo.getLedgerId() == ls.getLedgerId())) {
                        // Don't offload if the ledger has already been offloaded or is empty.
                        if (!ls.getOffloadContext().isComplete() && ls.getSize() > 0) {
                            ledgersToOffload.add(ls);
                        }
                    } else {
                        firstUnoffloaded = PositionFactory.create(ls.getLedgerId(), 0);
                        break;
                    }
                }
            }
        }

        if (pendingTermination != null) {
            // On failure, retry the request against the remaining eligible prefix.
            pendingTermination.whenComplete((position, error) -> asyncOffloadPrefix(requestOffloadTo, callback, ctx));
            return;
        }

        if (ledgersToOffload.isEmpty()) {
            log.info("No ledgers to offload");
            callback.offloadComplete(firstUnoffloaded, ctx);
            return;
        }

        if (offloadMutex.tryLock()) {
            log.info().attr("ledgers", ledgersToOffload.stream()
                            .map(LedgerInfo::getLedgerId).collect(Collectors.toList()))
                    .log("Going to offload ledgers");

            CompletableFuture<Position> promise = new CompletableFuture<>();
            promise.whenComplete((result, exception) -> {
                offloadMutex.unlock();
                if (exception != null) {
                    callback.offloadFailed(ManagedLedgerException.getManagedLedgerException(exception), ctx);
                } else {
                    callback.offloadComplete(result, ctx);
                }
            });
            offloadLoop(promise, ledgersToOffload, firstUnoffloaded, Optional.empty());
        } else {
            callback.offloadFailed(
                    new ManagedLedgerException.OffloadInProgressException("Offload operation already running"), ctx);
        }
    }

    void offloadLoop(CompletableFuture<Position> promise, Queue<LedgerInfo> ledgersToOffload,
            Position firstUnoffloaded, Optional<Throwable> firstError) {
        // The loop continues from callbacks of the previous ledger's offload, where a synchronous throw would be
        // lost. Complete the promise instead so that the offload mutex is released.
        try {
            offloadNextLedger(promise, ledgersToOffload, firstUnoffloaded, firstError);
        } catch (Throwable t) {
            failOffload(promise, t);
        }
    }

    private void offloadNextLedger(CompletableFuture<Position> promise, Queue<LedgerInfo> ledgersToOffload,
            Position firstUnoffloaded, Optional<Throwable> firstError) {
        State currentState = getState();
        if (currentState == State.Closed) {
            promise.completeExceptionally(new ManagedLedgerAlreadyClosedException(
                    String.format("managed ledger [%s] has already closed", name)));
            return;
        }
        if (currentState.isFenced()) {
            promise.completeExceptionally(new ManagedLedgerFencedException(
                    String.format("managed ledger [%s] is fenced", name)));
            return;
        }
        LedgerInfo info = ledgersToOffload.poll();
        // The list can be outdated: a manual offload builds it before it takes the offload mutex, and the offload that
        // held the mutex until then can have completed some of its ledgers. Offloading such a ledger again would delete
        // the completed data.
        while (info != null && isOffloadComplete(info.getLedgerId())) {
            log.info().attr("ledgerId", info.getLedgerId()).log("Skipping ledger that is already offloaded");
            info = ledgersToOffload.poll();
        }
        if (info == null) {
            if (firstError.isPresent()) {
                promise.completeExceptionally(firstError.get());
            } else {
                promise.complete(firstUnoffloaded);
            }
        } else {
            long ledgerId = info.getLedgerId();
            UUID uuid = UUID.randomUUID();
            Map<String, String> extraMetadata = Map.of("ManagedLedgerName", name);

            String driverName = config.getLedgerOffloader().getOffloadDriverName();
            Map<String, String> driverMetadata = config.getLedgerOffloader().getOffloadDriverMetadata();

            prepareLedgerInfoForOffloaded(ledgerId, uuid, driverName, driverMetadata)
                .thenCompose((ignore) -> getLedgerHandle(ledgerId))
                .thenCompose(h -> {
                    // only wrap the handle when the offload read throttling is enabled, so that
                    // the offloader receives the raw handle with the default configuration
                    AsyncTokenBucket offloadTokenBucket = factory.getOffloadTokenBucket();
                    return offloadTokenBucket != null
                            ? OffloadReadHandle.create(h, offloadTokenBucket, scheduledExecutor)
                            : CompletableFuture.completedFuture(h);
                })
                .thenCompose(readHandle -> config.getLedgerOffloader().offload(readHandle, uuid, extraMetadata))
                .thenCompose((ignore) -> {
                        return Retries.run(Backoff.exponentialJittered(TimeUnit.SECONDS.toMillis(1),
                                                                       TimeUnit.HOURS.toMillis(1)).limit(10),
                                           FAIL_ON_CONFLICT,
                                           () -> completeLedgerInfoForOffloaded(ledgerId, uuid),
                                           scheduledExecutor, name)
                            .whenComplete((ignore2, exception) -> {
                                    if (exception != null) {
                                        Throwable e = FutureUtil.unwrapCompletionException(exception);
                                        if (e instanceof MetaStoreException) {
                                            // When a MetaStore exception happens, we can not make sure the metadata
                                            // update is failed or not. Because we have a retry on the connection loss,
                                            // it is possible to get a BadVersion or other exception after retrying.
                                            // So we don't clean up the data if it has metadata operation exception.
                                            log.error().attr("ledgerId", ledgerId).attr("uuid", uuid)
                                                    .exception(exception)
                                                    .log("Failed to update offloaded metadata,"
                                                            + " the offloaded data will not be cleaned up");
                                            return;
                                        } else {
                                            log.error().attr("ledgerId", ledgerId).attr("uuid", uuid)
                                                    .exception(exception)
                                                    .log("Failed to offload data,"
                                                            + " clean up the offloaded data");
                                        }
                                        OffloadUtils.cleanupOffloaded(
                                            ledgerId, uuid, config,
                                            driverMetadata,
                                            "Failed to complete offload metadata: " + e.getClass().getSimpleName(),
                                            name, scheduledExecutor);
                                    }
                                });
                    })
                .whenComplete((ignore, exception) -> {
                        if (exception != null) {
                            lastOffloadFailureTimestamp = System.currentTimeMillis();
                            log.warn().attr("ledgerId", ledgerId)
                                    .attr("uuid", uuid)
                                    .attr("timestamp", lastOffloadFailureTimestamp)
                                    .exception(exception).log("Exception occurred during offload");
                            Position newFirstUnoffloaded = PositionFactory.create(ledgerId, 0);
                            if (newFirstUnoffloaded.compareTo(firstUnoffloaded) > 0) {
                                newFirstUnoffloaded = firstUnoffloaded;
                            }
                            Optional<Throwable> errorToReport = firstError;
                            synchronized (ManagedLedgerImpl.this) {
                                // if the ledger doesn't exist anymore, ignore the error
                                if (ledgers.containsKey(ledgerId)) {
                                    errorToReport = Optional.of(firstError.orElse(exception));
                                }
                            }

                            offloadLoop(promise, ledgersToOffload,
                                        newFirstUnoffloaded,
                                        errorToReport);
                        } else {
                            lastOffloadSuccessTimestamp = System.currentTimeMillis();
                            log.info().attr("ledgerId", ledgerId)
                                    .attr("timestamp", lastOffloadSuccessTimestamp)
                                    .log("Offload succeed");
                            lastOffloadLedgerId = ledgerId;
                            invalidateReadHandle(ledgerId);
                            offloadLoop(promise, ledgersToOffload, firstUnoffloaded, firstError);
                        }
                    });
        }
    }

    private boolean isOffloadComplete(long ledgerId) {
        LedgerInfo info = ledgers.get(ledgerId);
        return info != null && info.hasOffloadContext() && info.getOffloadContext().isComplete();
    }

    interface LedgerInfoTransformation {
        LedgerInfo transform(LedgerInfo oldInfo) throws ManagedLedgerException;
    }

    static final Predicate<Throwable> FAIL_ON_CONFLICT = (throwable) -> {
        // The future of the offload completion fails with a CompletionException, which Retries.NonFatalPredicate
        // treats as fatal, so the cause has to be tested. A BadVersionException is final as well: the metadata
        // version is stale and the managed ledger is fenced, so a retry could not succeed.
        Throwable cause = FutureUtil.unwrapCompletionException(throwable);
        return !(cause instanceof OffloadConflict) && !(cause instanceof BadVersionException)
                && Retries.NonFatalPredicate.test(cause);
    };

    static class OffloadConflict extends ManagedLedgerException {
        private static final long serialVersionUID = 1L;

        OffloadConflict(String msg) {
            super(msg);
        }
    }

    private CompletableFuture<Void> transformLedgerInfo(long ledgerId, LedgerInfoTransformation transformation) {
        CompletableFuture<Void> promise = new CompletableFuture<>();

        tryTransformLedgerInfo(ledgerId, transformation, promise);

        return promise;
    }

    private void tryTransformLedgerInfo(long ledgerId, LedgerInfoTransformation transformation,
            CompletableFuture<Void> finalPromise) {
        final CompletableFuture<Void> unlockingPromise;
        synchronized (this) {
            if (!metadataMutex.tryLock()) {
                unlockingPromise = null;
            } else {
                unlockingPromise = new CompletableFuture<>();
                try {
                    LedgerInfo oldInfo = ledgers.get(ledgerId);
                    if (oldInfo == null) {
                        throw new OffloadConflict(
                                "Ledger " + ledgerId + " no longer exists in ManagedLedger, likely trimmed");
                    }
                    LedgerInfo newInfo = transformation.transform(oldInfo);
                    final HashMap<Long, LedgerInfo> newLedgers = new HashMap<>(ledgers);
                    newLedgers.put(ledgerId, newInfo);
                    ManagedLedgerInfo info = buildManagedLedgerInfo(newLedgers);
                    try {
                        store.asyncUpdateLedgerIds(name, info, ledgersStat,
                                new MetaStoreCallback<>() {
                                    @Override
                                    public void operationComplete(Void result, Stat stat) {
                                        ledgersStat = stat;
                                        ledgers.computeIfPresent(ledgerId, (id, existing) -> {
                                            LedgerInfo merged = new LedgerInfo();
                                            merged.copyFrom(newInfo);
                                            merged.clearEntries().clearSize().clearTimestamp();
                                            if (existing.hasEntries()) {
                                                merged.setEntries(existing.getEntries());
                                            }
                                            if (existing.hasSize()) {
                                                merged.setSize(existing.getSize());
                                            }
                                            if (existing.hasTimestamp()) {
                                                merged.setTimestamp(existing.getTimestamp());
                                            }
                                            return merged;
                                        });
                                        unlockingPromise.complete(null);
                                    }

                                    @Override
                                    public void operationFailed(MetaStoreException e) {
                                        try {
                                            handleBadVersion(e);
                                        } finally {
                                            unlockingPromise.completeExceptionally(e);
                                        }
                                    }
                                });
                    } catch (Throwable t) {
                        // The write may already have been submitted. Offload must keep the data in that case.
                        unlockingPromise.completeExceptionally(t instanceof MetaStoreException
                                ? t : new MetaStoreException(t));
                    }
                } catch (Throwable t) {
                    unlockingPromise.completeExceptionally(t);
                }
            }
        }
        if (unlockingPromise == null) {
            try {
                scheduledExecutor.schedule(
                        () -> tryTransformLedgerInfo(ledgerId, transformation, finalPromise), 100,
                        TimeUnit.MILLISECONDS);
            } catch (Throwable t) {
                finalPromise.completeExceptionally(t);
            }
            return;
        }

        // Register outside the monitor: a synchronous failure or an inline store callback may have
        // already completed the update. Completing finalPromise can run the caller's callbacks inline.
        unlockingPromise.whenComplete((res, ex) -> {
            metadataMutex.unlock();
            if (ex != null) {
                finalPromise.completeExceptionally(ex);
            } else {
                finalPromise.complete(res);
            }
        });
    }

    private CompletableFuture<Void> prepareLedgerInfoForOffloaded(long ledgerId, UUID uuid, String offloadDriverName,
            Map<String, String> offloadDriverMetadata) {
        log.info().attr("ledgerId", ledgerId).attr("uuid", uuid).log("Preparing metadata to offload ledger");
        AtomicReference<LedgerInfo> previousAttempt = new AtomicReference<>();
        return transformLedgerInfo(ledgerId,
                                   (oldInfo) -> {
                                       if (oldInfo.getOffloadContext().hasUidMsb()) {
                                           previousAttempt.set(oldInfo);
                                       }
                                       LedgerInfo newInfo = new LedgerInfo();
                                       newInfo.copyFrom(oldInfo);
                                       newInfo.setOffloadContext()
                                           .setUidMsb(uuid.getMostSignificantBits())
                                           .setUidLsb(uuid.getLeastSignificantBits());
                                       OffloadUtils.setOffloadDriverMetadata(
                                           newInfo,
                                           offloadDriverName,
                                           offloadDriverMetadata
                                       );
                                       return newInfo;
                                   })
            .whenComplete((result, exception) -> {
                    if (exception != null) {
                        log.warn().attr("ledgerId", ledgerId)
                                .attr("uuid", uuid)
                                .exception(exception).log("Failed to prepare ledger for offload");
                    } else {
                        log.info().attr("ledgerId", ledgerId)
                                .attr("uuid", uuid)
                                .log("Metadata prepared for offload");
                        // The previous attempt can be complete in the metadata store without this broker knowing it.
                        // This write only succeeds if the broker's metadata was current, so the data of the previous
                        // attempt must not be deleted until it has succeeded.
                        if (previousAttempt.get() != null) {
                            cleanupPreviousOffloadAttempt(previousAttempt.get(), uuid);
                        }
                    }
                });
    }

    private void cleanupPreviousOffloadAttempt(LedgerInfo previousInfo, UUID uuid) {
        long ledgerId = previousInfo.getLedgerId();
        UUID oldUuid = new UUID(previousInfo.getOffloadContext().getUidMsb(),
                                previousInfo.getOffloadContext().getUidLsb());
        log.info().attr("ledgerId", ledgerId)
                .attr("oldUuid", oldUuid)
                .attr("uuid", uuid)
                .log("Found previous offload attempt, cleaning up");
        OffloadUtils.cleanupOffloaded(
            ledgerId,
            oldUuid,
            config,
            OffloadUtils.getOffloadDriverMetadata(previousInfo,
                config.getLedgerOffloader().getOffloadDriverMetadata()),
            "Previous failed offload",
            name,
            scheduledExecutor);
    }

    private CompletableFuture<Void> completeLedgerInfoForOffloaded(long ledgerId, UUID uuid) {
        log.info().attr("ledgerId", ledgerId).attr("uuid", uuid).log("Completing metadata for offload");
        return transformLedgerInfo(ledgerId,
                                   (oldInfo) -> {
                                       UUID existingUuid = new UUID(oldInfo.getOffloadContext().getUidMsb(),
                                                                    oldInfo.getOffloadContext().getUidLsb());
                                       if (existingUuid.equals(uuid)) {
                                           LedgerInfo newInfo = new LedgerInfo();
                                           newInfo.copyFrom(oldInfo);
                                           newInfo.setOffloadContext()
                                               .setTimestamp(clock.millis())
                                               .setComplete(true);

                                           String driverName = OffloadUtils.getOffloadDriverName(
                                               oldInfo, config.getLedgerOffloader().getOffloadDriverName());
                                           Map<String, String> driverMetadata = OffloadUtils.getOffloadDriverMetadata(
                                               oldInfo, config.getLedgerOffloader().getOffloadDriverMetadata());
                                           OffloadUtils.setOffloadDriverMetadata(
                                               newInfo,
                                               driverName,
                                               driverMetadata
                                           );
                                           return newInfo;
                                       } else {
                                           throw new OffloadConflict(
                                                   "Existing UUID(" + existingUuid + ") in metadata for offload"
                                                   + " of ledgerId " + ledgerId + " does not match the UUID(" + uuid
                                                   + ") for the offload we are trying to complete");
                                       }
                                   })
            .whenComplete((result, exception) -> {
                    if (exception == null) {
                        log.info().attr("ledgerId", ledgerId).attr("uuid", uuid).log("End Offload");
                    } else {
                        log.warn().attr("ledgerId", ledgerId)
                                .attr("uuid", uuid)
                                .exception(exception).log("Failed to complete offload");
                    }
                });
    }

    /**
     * Compare two positions. It is different with {@link Position#compareTo(Position)} when the params are invalid.
     * For example: position-1 is "1:{latest entry}", and position-2 is "2:-1", they are the same position.
     */
    @VisibleForTesting
    int comparePositions(Position pos1, Position pos2) {
        if (pos1 == null || pos2 == null) {
            throw new IllegalArgumentException("Positions must not be null");
        }
        if (ledgers.isEmpty() || pos1.getLedgerId() < getFirstPosition().getLedgerId()
                || pos2.getLedgerId() < getFirstPosition().getLedgerId()
                || pos1.getLedgerId() > getLastPosition().getLedgerId()
                || pos2.getLedgerId() > getLastPosition().getLedgerId()) {
            return pos1.compareTo(pos2);
        }
        if (pos1.getLedgerId() == pos2.getLedgerId()) {
            return Long.compare(pos1.getEntryId(), pos2.getEntryId());
        }
        if (!isValidPosition(pos1) || !isValidPosition(pos2)) {
            return getNextValidPosition(pos1).compareTo(getNextValidPosition(pos2));
        }
        return pos1.compareTo(pos2);
    }

    /**
     * Get the number of entries between a contiguous range of two positions.
     *
     * @param range
     *            the position range
     * @return the count of entries
     */
    public long getNumberOfEntries(Range<Position> range) {
        Position fromPosition = range.lowerEndpoint();
        boolean fromIncluded = range.lowerBoundType() == BoundType.CLOSED;
        Position toPosition = range.upperEndpoint();
        boolean toIncluded = range.upperBoundType() == BoundType.CLOSED;
        if (comparePositions(fromPosition, toPosition) > 0) {
            log.warn().attr("fromPosition", fromPosition)
                    .attr("toPosition", toPosition)
                    .log("Getting number of entries with an invalid range");
            throw new IllegalArgumentException("Invalid range " + range);
        }

        // 1. If the "fromPosition" is after "toPosition", then there is no entry in the range.
        // 2. If both "formPosition" and "toPosition" have negative entry id amd in the same ledger, then there is no
        //    entry in the range.
        if (fromPosition.getLedgerId() > toPosition.getLedgerId()
            || (fromPosition.getLedgerId() == toPosition.getLedgerId()
                && fromPosition.getEntryId() > toPosition.getEntryId())
            || (fromPosition.getLedgerId() == toPosition.getLedgerId()
                && fromPosition.getEntryId() < 0 && toPosition.getEntryId() < 0)) {
            return 0;
        }

        // If the 2 positions are in the same ledger.
        if (fromPosition.getLedgerId() == toPosition.getLedgerId()) {
            LedgerInfo li = ledgers.get(toPosition.getLedgerId());
            if (li != null) {
                // If the 2 positions are in the same ledger
                long count = toPosition.getEntryId() - fromPosition.getEntryId() - 1;
                count += fromIncluded && fromPosition.getEntryId() >= 0 ? 1 : 0;
                count += toIncluded && toPosition.getEntryId() >= 0 ? 1 : 0;
                return count;
            } else {
                // if the ledgerId is not in the ledgers, it means it has been deleted
                return 0;
            }
        }

        // If the "fromPosition.ledgerId" is larger than "toPosition.ledgerId".
        // 1. Add the entries in the ledger pointed by toPosition.
        // 2. Add the entries in the ledger pointed by fromPosition.
        // 3. Add the whole ledgers entries in between.
        long count = 0;

        // 1. Add the entries in the ledger pointed by toPosition.
        //    Add nothing if "toPosition" does not exit in "ledgers".
        //    Add nothing if "toPosition.entryId < 0".
        LedgerInfo toLedger = ledgers.get(toPosition.getLedgerId());
        if (toPosition.getEntryId() >= 0 && toLedger != null) {
            // To support the use case "cursor.getNumberOfEntries()", which will use a "toPosition" that is larger
            // than the LAC.
            // To support this case, use "Long.MAX_VALUE" if the ledger is the last one.
            long entriesInLedger = comparePositions(toPosition, lastConfirmedEntry) >= 0
                    || toPosition.getLedgerId() == lastConfirmedEntry.getLedgerId()
                    ? Long.MAX_VALUE : toLedger.getEntries();
            count += Math.min(toPosition.getEntryId(), entriesInLedger - 1);
            count += toIncluded ? 1 : 0;
        }

        // 2. Add the entries in the ledger pointed by fromPosition.
        //    Add nothing if "toPosition.entryId < 0".
        //    Add nothing if "toPosition" does not exit in "ledgers".
        LedgerInfo fromLedger = ledgers.get(fromPosition.getLedgerId());
        if (fromLedger != null) {
            if (fromPosition.getEntryId() < 0) {
                count += fromLedger.getEntries();
            } else {
                count += fromLedger.getEntries() - (fromPosition.getEntryId() + 1);
                count += fromIncluded ? 1 : 0;
            }
        }

        // 3. Add the whole ledgers entries in between
        for (LedgerInfo ls : ledgers.subMap(fromPosition.getLedgerId(), false, toPosition.getLedgerId(), false)
                .values()) {
            count += ls.getEntries();
        }

        return count;
    }

    /**
     * Get the entry position at a given distance from a given position.
     *
     * @param startPosition
     *            starting position
     * @param n
     *            number of entries to skip ahead
     * @param startRange
     *            specifies whether to include the start position in calculating the distance
     * @return the new position that is n entries ahead
     */
    @Override
    public Position getPositionAfterN(final Position startPosition, long n, PositionBound startRange) {
        long entriesToSkip = n;
        long currentLedgerId;
        long currentEntryId;
        if (startRange == PositionBound.startIncluded) {
            currentLedgerId = startPosition.getLedgerId();
            currentEntryId = startPosition.getEntryId();
        } else {
            Position nextValidPosition = getNextValidPosition(startPosition);
            currentLedgerId = nextValidPosition.getLedgerId();
            currentEntryId = nextValidPosition.getEntryId();
        }
        boolean lastLedger = false;
        long totalEntriesInCurrentLedger;
        while (entriesToSkip >= 0) {
            // for the current ledger, the number of entries written is deduced from the lastConfirmedEntry
            // for previous ledgers, LedgerInfo in ZK has the number of entries
            if (currentLedger != null && currentLedgerId == currentLedger.getId()) {
                lastLedger = true;
                if (currentLedgerEntries > 0) {
                    totalEntriesInCurrentLedger = lastConfirmedEntry.getEntryId() + 1;
                } else {
                    totalEntriesInCurrentLedger = 0;
                }
            } else {
                LedgerInfo ledgerInfo = ledgers.get(currentLedgerId);
                totalEntriesInCurrentLedger = ledgerInfo != null ? ledgerInfo.getEntries() : 0;
            }
            long unreadEntriesInCurrentLedger = totalEntriesInCurrentLedger > 0
                    ? totalEntriesInCurrentLedger - currentEntryId : 0;
            if (unreadEntriesInCurrentLedger >= entriesToSkip) {
                // if the current ledger has more entries than what we need to skip
                // then the return position is in the same ledger
                currentEntryId += entriesToSkip;
                break;
            } else {
                // skip remaining entry from the next ledger
                entriesToSkip -= unreadEntriesInCurrentLedger;
                if (lastLedger) {
                    // there are no more ledgers, return the last position
                    currentEntryId = totalEntriesInCurrentLedger;
                    break;
                }
                Long nextLedgerId = ledgers.higherKey(currentLedgerId);
                if (nextLedgerId == null) {
                    // Recovery may leave no current handle. Do not count the last retained ledger twice.
                    Position last = lastConfirmedEntry;
                    if (last.getEntryId() >= 0 && ledgerExists(last.getLedgerId())) {
                        return last;
                    }
                    Position previous = getPreviousPosition(PositionFactory.create(last.getLedgerId(), -1));
                    return previous.getEntryId() >= 0 ? previous : last;
                }
                currentLedgerId = nextLedgerId;
                currentEntryId = 0;
            }
        }

        Position positionToReturn = getPreviousPosition(PositionFactory.create(currentLedgerId, currentEntryId));
        if (positionToReturn.compareTo(lastConfirmedEntry) > 0) {
            positionToReturn = lastConfirmedEntry;
        }
        log.debug().attr("startPosition", startPosition)
                .attr("startIncluded", startRange)
                .attr("returnPosition", positionToReturn)
                .log("getPositionAfterN");

        return positionToReturn;
    }

    public boolean isNoMessagesAfterPos(Position pos) {
        Position lac = getLastConfirmedEntry();
        return isNoMessagesAfterPosForSpecifiedLac(lac, pos);
    }

    private boolean isNoMessagesAfterPosForSpecifiedLac(Position specifiedLac, Position pos) {
        if (pos.compareTo(specifiedLac) >= 0) {
            return true;
        }
        if (specifiedLac.getEntryId() < 0) {
            // Calculate the meaningful LAC.
            Position actLac = getPreviousPosition(specifiedLac);
            if (actLac.getEntryId() >= 0) {
                return pos.compareTo(actLac) >= 0;
            } else {
                // If the actual LAC is still not meaningful.
                if (actLac.equals(specifiedLac)) {
                    // No entries in maneged ledger.
                    return true;
                } else {
                    // Continue to find a valid LAC.
                    return isNoMessagesAfterPosForSpecifiedLac(actLac, pos);
                }
            }
        }
        return false;
    }

    /**
     * Get the entry position that come before the specified position in the message stream, using information from the
     * ledger list and each ledger entries count.
     *
     * @param position
     *            the current position
     * @return the previous position
     */
    @Override
    public Position getPreviousPosition(Position position) {
        if (position.getEntryId() > 0) {
            return PositionFactory.create(position.getLedgerId(), position.getEntryId() - 1);
        }

        // The previous position will be the last position of an earlier ledgers
        NavigableMap<Long, LedgerInfo> headMap = ledgers.headMap(position.getLedgerId(), false);

        final Map.Entry<Long, LedgerInfo> firstEntry = headMap.firstEntry();
        if (firstEntry == null) {
            // There is no previous ledger, return an invalid position in the current ledger
            return PositionFactory.create(position.getLedgerId(), -1);
        }

        // We need to find the most recent non-empty ledger
        for (long ledgerId : headMap.descendingKeySet()) {
            LedgerInfo li = headMap.get(ledgerId);
            if (li != null && li.getEntries() > 0) {
                return PositionFactory.create(li.getLedgerId(), li.getEntries() - 1);
            }
        }

        // in case there are only empty ledgers, we return a position in the first one
        return PositionFactory.create(firstEntry.getKey(), -1);
    }

    /**
     * Validate whether a specified position is valid for the current managed ledger.
     *
     * @param position
     *            the position to validate
     * @return true if the position is valid, false otherwise
     */
    public boolean isValidPosition(Position position) {
        Position lac = lastConfirmedEntry;
        log.debug().attr("position", position).attr("lastConfirmedEntry", lac).log("IsValid position");

        if (!ledgers.containsKey(position.getLedgerId())){
            return false;
        } else if (position.getEntryId() < 0) {
            return false;
        } else if (currentLedger != null && position.getLedgerId() == currentLedger.getId()) {
            // If current ledger is empty, the largest read position can be "{current_ledger: 0}".
            // Else, the read position can be set to "{LAC + 1}" when subscribe at LATEST,
            return (position.getLedgerId() == lac.getLedgerId() && position.getEntryId() <= lac.getEntryId() + 1)
                    || position.getEntryId() == 0;
        } else if (position.getLedgerId() == lac.getLedgerId()) {
            // The ledger witch maintains LAC was closed, and there is an empty current ledger.
            // If entry id is larger than LAC, it should be "{current_ledger: 0}".
            return position.getEntryId() <= lac.getEntryId();
        } else {
            // Look in the ledgers map
            LedgerInfo ls = ledgers.get(position.getLedgerId());

            if (ls == null) {
                if (position.getLedgerId() < lac.getLedgerId()) {
                    // Pointing to a non-existing ledger that is older than the current ledger is invalid
                    return false;
                } else {
                    // Pointing to a non-existing ledger is only legitimate if the ledger was empty
                    return position.getEntryId() == 0;
                }
            }

            return position.getEntryId() < ls.getEntries();
        }
    }

    public boolean ledgerExists(long ledgerId) {
        return ledgers.get(ledgerId) != null;
    }

    public Long getNextValidLedger(long ledgerId) {
        return ledgers.ceilingKey(ledgerId + 1);
    }

    @Override
    public Position getNextValidPosition(final Position position) {
        return getValidPositionAfterSkippedEntries(position, 1);
    }

    public Position getValidPositionAfterSkippedEntries(final Position position, int skippedEntryNum) {
        Position skippedPosition = position.getPositionAfterEntries(skippedEntryNum);
        while (!isValidPosition(skippedPosition)) {
            Long nextLedgerId = ledgers.ceilingKey(skippedPosition.getLedgerId() + 1);
            // This means it has jumped to the last position
            if (nextLedgerId == null) {
                if (currentLedgerEntries == 0 && currentLedger != null) {
                    return PositionFactory.create(currentLedger.getId(), 0);
                }
                return lastConfirmedEntry.getNext();
            }
            skippedPosition = PositionFactory.create(nextLedgerId, 0);
        }
        return skippedPosition;
    }

    public Position getFirstPosition() {
        Map.Entry<Long, LedgerInfo> firstLedger = ledgers.firstEntry();
        Position lastPosition = lastConfirmedEntry;
        if (firstLedger == null) {
            if (state == State.Terminated) {
                // A recovered terminated ledger can have no retained data ledgers. Its final position
                // is still the boundary for a new cursor, including when the ledger was always empty.
                return lastPosition;
            }
            return PositionFactory.create(lastPosition.getLedgerId(), -1);
        }
        long ledgerId = firstLedger.getKey();
        if (ledgerId > lastPosition.getLedgerId()) {
            checkState(firstLedger.getValue().getEntries() == 0);
            ledgerId = lastPosition.getLedgerId();
        }
        return PositionFactory.create(ledgerId, -1);
    }

    private boolean hasNoRetainedEntriesForEarliestCursor() {
        Map.Entry<Long, LedgerInfo> firstLedger = ledgers.firstEntry();
        return firstLedger == null || firstLedger.getKey() > lastConfirmedEntry.getLedgerId();
    }

    /**
     * Returns the initial mark-delete position for a new non-durable {@link InitialPosition#Earliest} cursor.
     * While an in-flight trim has temporarily removed older ledgers leaving no retained entries in memory,
     * return {@code lastConfirmedEntry} so the mark-delete position matches the empty backlog even if the trim
     * rolls back. Outside an in-flight trim this behaves identically to {@link #getFirstPosition()}.
     */
    private Position getInitialNonDurableEarliestPosition() {
        Map.Entry<Long, LedgerInfo> firstLedger = ledgers.firstEntry();
        Position lastPosition = lastConfirmedEntry;
        if (firstLedger == null) {
            if (state == State.Terminated || inFlightTrim != null) {
                return lastPosition;
            }
            return PositionFactory.create(lastPosition.getLedgerId(), -1);
        }
        long ledgerId = firstLedger.getKey();
        if (ledgerId > lastPosition.getLedgerId()) {
            checkState(firstLedger.getValue().getEntries() == 0);
            if (inFlightTrim != null) {
                return lastPosition;
            }
            ledgerId = lastPosition.getLedgerId();
        }
        return PositionFactory.create(ledgerId, -1);
    }

    Position getLastPosition() {
        return lastConfirmedEntry;
    }

    @Override
    public ManagedCursor getSlowestConsumer() {
        return cursors.getSlowestCursor();
    }

    Position getMarkDeletePositionOfSlowestConsumer() {
        ManagedCursor slowestCursor = getSlowestConsumer();
        return slowestCursor == null ? null : slowestCursor.getMarkDeletedPosition();
    }

    /**
     * Counts an added entry and makes it the last confirmed entry, as one update for
     * {@link #getLastPositionAndCounter()}. The other updates of {@code lastConfirmedEntry} leave the counter
     * unchanged, so they don't take the lock.
     */
    void updateLastPositionAndCounter(Position addedEntry) {
        long stamp = lastPositionAndCounterLock.writeLock();
        try {
            ENTRIES_ADDED_COUNTER_UPDATER.incrementAndGet(this);
            lastConfirmedEntry = addedEntry;
        } finally {
            lastPositionAndCounterLock.unlockWrite(stamp);
        }
    }

    /**
     * Get the last position written in the managed ledger, alongside with the associated counter.
     */
    Pair<Position, Long> getLastPositionAndCounter() {
        // An added entry updates the two values under the write lock: check that no add overlapped the reads, or the
        // counter can include an entry that the position doesn't point to yet
        long stamp = lastPositionAndCounterLock.tryOptimisticRead();
        Position pos = lastConfirmedEntry;
        long count = ENTRIES_ADDED_COUNTER_UPDATER.get(this);
        if (!lastPositionAndCounterLock.validate(stamp)) {
            // Fallback to read lock
            stamp = lastPositionAndCounterLock.readLock();
            try {
                pos = lastConfirmedEntry;
                count = ENTRIES_ADDED_COUNTER_UPDATER.get(this);
            } finally {
                lastPositionAndCounterLock.unlockRead(stamp);
            }
        }
        return Pair.of(pos, count);
    }

    /**
     * Get the first position written in the managed ledger, alongside with the associated counter.
     */
    Pair<Position, Long> getFirstPositionAndCounter() {
        Position pos;
        long count;
        Pair<Position, Long> lastPositionAndCounter;

        do {
            pos = getInitialNonDurableEarliestPosition();
            lastPositionAndCounter = getLastPositionAndCounter();
            count = lastPositionAndCounter.getRight()
                    - getNumberOfEntries(Range.openClosed(pos, lastPositionAndCounter.getLeft()));
        } while (pos.compareTo(getInitialNonDurableEarliestPosition()) != 0
                || lastPositionAndCounter.getLeft().compareTo(getLastPosition()) != 0);
        return Pair.of(pos, count);
    }

    /**
     * Compute the consumed-entry counter associated with a fixed starting position.
     */
    Pair<Position, Long> getPositionAndCounter(Position pos) {
        long count;
        Pair<Position, Long> lastPositionAndCounter;

        do {
            lastPositionAndCounter = getLastPositionAndCounter();
            count = lastPositionAndCounter.getRight()
                    - getNumberOfEntries(Range.openClosed(pos, lastPositionAndCounter.getLeft()));
        } while (lastPositionAndCounter.getLeft().compareTo(getLastPosition()) != 0);
        return Pair.of(pos, count);
    }

    public void activateCursor(ManagedCursor cursor) {
        synchronized (activeCursors) {
            if (activeCursors.get(cursor.getName()) == null) {
                activeCursors.add(cursor, getCursorPositionForCacheEviction(cursor));
            }
        }
    }

    public void deactivateCursor(ManagedCursor cursor) {
        synchronized (activeCursors) {
            if (isCursorActive(cursor) && activeCursors.removeCursor(cursor.getName())) {
                invalidateEntriesUpToSlowestReaderPosition();
            }
        }
    }

    public int getNumberOfCursorsAtSamePositionOrBefore(ManagedCursor cursor) {
        return activeCursors.getNumberOfCursorsAtSamePositionOrBefore(cursor);
    }


    public void removeWaitingCursor(ManagedCursor cursor) {
        ((ManagedCursorImpl) cursor).removeWaitingCursorRequested(() -> {
            // remove only if the cursor has been registered
            this.waitingCursors.remove(cursor);
        });
    }

    public void addWaitingCursor(ManagedCursorImpl cursor) {
        cursor.addWaitingCursorRequested(() -> {
            // add only if the cursor has not been registered
            this.waitingCursors.add(cursor);
        });
    }

    public boolean isCursorActive(ManagedCursor cursor) {
        return activeCursors.get(cursor.getName()) == cursor;
    }

    @VisibleForTesting
    protected boolean currentLedgerIsFull() {
        if (!factory.isMetadataServiceAvailable()) {
            // We don't want to trigger metadata operations if we already know that we're currently disconnected
            return false;
        }

        boolean spaceQuotaReached = (currentLedgerEntries >= config.getMaxEntriesPerLedger()
                || currentLedgerSize >= (config.getMaxSizePerLedgerMb() * MegaByte));

        long timeSinceLedgerCreationMs = clock.millis() - lastLedgerCreatedTimestamp;
        boolean maxLedgerTimeReached = timeSinceLedgerCreationMs >= config.getMaximumRolloverTimeMs();

        if (spaceQuotaReached || maxLedgerTimeReached) {
            if (config.getMinimumRolloverTimeMs() > 0) {

                boolean switchLedger = timeSinceLedgerCreationMs >= config.getMinimumRolloverTimeMs();
                log.debug().attr("diffMs", () -> clock.millis() - lastLedgerCreatedTimestamp)
                        .attr("thresholdMs", config.getMinimumRolloverTimeMs())
                        .attr("switchLedger", switchLedger).log("Checking ledger rollover");
                return switchLedger;
            } else {
                return true;
            }
        } else {
            return false;
        }
    }

    public List<LedgerInfo> getLedgersInfoAsList() {
        return Lists.newArrayList(ledgers.values());
    }

    @Override
    public NavigableMap<Long, LedgerInfo> getLedgersInfo() {
        return ledgers;
    }

    protected ManagedLedgerInfo getManagedLedgerInfo() {
        return buildManagedLedgerInfo(ledgers);
    }

    private ManagedLedgerInfo getManagedLedgerInfo(LedgerInfo newLedger) {
        ManagedLedgerInfo mlInfo = new ManagedLedgerInfo();
        mlInfo.addAllLedgerInfos(ledgers.values());
        mlInfo.addLedgerInfo().copyFrom(newLedger);
        return buildManagedLedgerInfo(mlInfo);
    }
    private ManagedLedgerInfo buildManagedLedgerInfo(Map<Long, LedgerInfo> ledgers) {
        return buildManagedLedgerInfo(ledgers, propertiesMap);
    }

    private ManagedLedgerInfo buildManagedLedgerInfo(Map<Long, LedgerInfo> ledgers,
                                                      Map<String, String> properties) {
        ManagedLedgerInfo mlInfo = new ManagedLedgerInfo();
        mlInfo.addAllLedgerInfos(ledgers.values());
        return buildManagedLedgerInfo(mlInfo, properties);
    }

    private ManagedLedgerInfo buildManagedLedgerInfo(ManagedLedgerInfo mlInfo) {
        return buildManagedLedgerInfo(mlInfo, propertiesMap);
    }

    private ManagedLedgerInfo buildManagedLedgerInfo(ManagedLedgerInfo mlInfo,
                                                      Map<String, String> properties) {
        Position terminatedPosition = persistedTerminationPosition;
        if (terminatedPosition != null) {
            setTerminatedPosition(mlInfo, terminatedPosition);
        }
        if (managedLedgerInterceptor != null) {
            managedLedgerInterceptor.onUpdateManagedLedgerInfo(properties);
        }
        for (Map.Entry<String, String> property : properties.entrySet()) {
            mlInfo.addProperty().setKey(property.getKey()).setValue(property.getValue());
        }

        return mlInfo;
    }

    private static void setTerminatedPosition(ManagedLedgerInfo info, Position position) {
        info.setTerminatedPosition()
                .setLedgerId(position.getLedgerId())
                .setEntryId(position.getEntryId());
    }

    /**
     * Throws an exception if the managed ledger has been previously fenced.
     *
     * @throws ManagedLedgerException
     */
    private void checkFenced() throws ManagedLedgerException {
        if (STATE_UPDATER.get(this).isFenced()) {
            log.error("Attempted to use a fenced managed ledger");
            throw new ManagedLedgerFencedException();
        }
    }

    private void checkManagedLedgerIsOpen() throws ManagedLedgerException {
        if (STATE_UPDATER.get(this) == State.Closed) {
            throw new ManagedLedgerException("ManagedLedger " + name + " has already been closed");
        }
    }

    @VisibleForTesting
    public synchronized void setFenced() {
        setFenced(new ManagedLedgerFencedException("ManagedLedger " + name + " is fenced"));
    }

    private synchronized void setFenced(ManagedLedgerFencedException pendingAddsException) {
        if (state == State.Closed) {
            // Preserve the terminal state so late cursor recovery releases its local handle.
            return;
        }
        log.info().log("Moving to Fenced state");
        State prev = STATE_UPDATER.getAndSet(this, State.Fenced);
        if (prev != State.Fenced) {
            afterRolloverAdd(() -> clearPendingAddEntries(pendingAddsException));
        }
    }

    synchronized void setFencedForDeletion() {
        log.info().log("Moving to FencedForDeletion state");
        State prev = STATE_UPDATER.getAndSet(this, State.FencedForDeletion);
        restorePendingEmptyLedger();
        if (cursorsRecoveredWhileFenced != null) {
            // Truncation and cursor deletion both need these cursors in the container.
            cursorsRecoveredWhileFenced.forEach(this::addCursor);
            cursorsRecoveredWhileFenced = null;
        }
        if (prev != State.FencedForDeletion) {
            afterRolloverAdd(() -> clearPendingAddEntries(new ManagedLedgerFencedException("ManagedLedger "
                + name + " is fenced")));
        }
    }

    MetaStore getStore() {
        return store;
    }

    @Override
    public ManagedLedgerConfig getConfig() {
        return config;
    }

    /** Returns the read-completion policy captured when this ledger was opened. */
    boolean isReadEntriesCallbackInline() {
        return readEntriesCallbackInline;
    }

    boolean isCacheEvictionByExpectedReadCount() {
        return cacheEvictionByExpectedReadCount;
    }

    /**
     * Whether storage reads use the BookKeeper batch read API: it must be enabled in the config and supported by
     * the BookKeeper client (v2 wire protocol with batch reads enabled in its configuration).
     */
    public boolean isBatchReadEnabled() {
        return batchReadSupported && config.isBatchReadEnabled();
    }

    @Override
    public void setConfig(ManagedLedgerConfig config) {
        this.config = config;
        this.maximumRolloverTimeMs = getMaximumRolloverTimeMs(config);
        this.cursors.forEach(c -> c.setThrottleMarkDelete(config.getThrottleMarkDelete()));
    }

    private static long getMaximumRolloverTimeMs(ManagedLedgerConfig config) {
        return (long) (config.getMaximumRolloverTimeMs() * (1 + random.nextDouble() * 5 / 100.0));
    }

    interface ManagedLedgerInitializeLedgerCallback {
        void initializeComplete();

        void initializeFailed(ManagedLedgerException e);
    }

    // Expose internal values for debugging purposes
    public long getEntriesAddedCounter() {
        return ENTRIES_ADDED_COUNTER_UPDATER.get(this);
    }

    public long getCurrentLedgerEntries() {
        return currentLedgerEntries;
    }

    public long getCurrentLedgerSize() {
        return currentLedgerSize;
    }

    public long getLastLedgerCreatedTimestamp() {
        return lastLedgerCreatedTimestamp;
    }

    public long getLastLedgerCreationFailureTimestamp() {
        return lastLedgerCreationFailureTimestamp;
    }

    public int getWaitingCursorsCount() {
        return waitingCursors.size();
    }

    @Override
    public int getPendingAddEntriesCount() {
        return pendingAddEntries.size();
    }

    @Override
    public Position getLastConfirmedEntry() {
        return lastConfirmedEntry;
    }

    public State getState() {
        return STATE_UPDATER.get(this);
    }

    @Override
    public long getCacheSize() {
        return entryCache.getSize();
    }

    protected boolean isReadOnly() {
        // Default managed ledger implementation is read-write
        return false;
    }

    /**
     * return BK error codes that are considered not likely to be recoverable.
     */
    private static boolean isBkErrorNotRecoverable(int rc) {
        switch (rc) {
        case Code.NoSuchLedgerExistsException:
        case Code.NoSuchLedgerExistsOnMetadataServerException:
        case Code.NoSuchEntryException:
            return true;

        default:
            return false;
        }
    }

    /**
     * Completes a legacy {@link OpenCallback} from the future of a builder-based ledger open. The callback runs on
     * the thread that completed the open; whatever it throws is logged here, because the stage returned by
     * {@code whenComplete} would otherwise swallow it.
     */
    static void completeOpenCallback(Logger log, long ledgerId, OpenCallback callback, ReadHandle handle,
                                     Throwable ex) {
        try {
            callback.openComplete(BKException.getExceptionCode(ex), (LedgerHandle) handle, null);
        } catch (Throwable t) {
            log.error().attr("ledgerId", ledgerId).exception(t).log("Ledger open callback failed");
        }
    }

    public static ManagedLedgerException createManagedLedgerException(int bkErrorCode) {
        if (bkErrorCode == BKException.Code.TooManyRequestsException) {
            return new TooManyRequestsException("Too many request error from bookies");
        } else if (isBkErrorNotRecoverable(bkErrorCode)) {
            if (isNoSuchLedgerExistsException(bkErrorCode)) {
                return new LedgerNotExistException(BKException.getMessage(bkErrorCode));
            } else {
                return new NonRecoverableLedgerException(BKException.getMessage(bkErrorCode));
            }
        }
        String message = BKException.getMessage(bkErrorCode) + " error code: " + bkErrorCode;
        if (bkErrorCode == Code.BookieHandleNotAvailableException || bkErrorCode == Code.LedgerRecoveryException) {
            return new ManagedLedgerException.LedgerUnavailableException(message);
        }
        return new ManagedLedgerException(message);
    }

    public static ManagedLedgerException createManagedLedgerException(Throwable t) {
        if (t == null) {
            return new ManagedLedgerException("Unknown exception");
        }
        Throwable cause = FutureUtil.unwrapCompletionException(t);
        if (cause instanceof org.apache.bookkeeper.client.api.BKException) {
            return createManagedLedgerException(((org.apache.bookkeeper.client.api.BKException) cause).getCode());
        } else if (cause instanceof ManagedLedgerException) {
            return (ManagedLedgerException) cause;
        } else {
            slog.error().exception(cause).log("Unknown exception for ManagedLedgerException");
            return new ManagedLedgerException("Other exception", cause);
        }
    }

    /**
     * Create ledger async and schedule a timeout task to check ledger-creation is complete else it fails the callback
     * with TimeoutException.
     *
     * @param bookKeeper
     * @param config
     * @param digestType
     * @param cb
     * @param metadata
     * @param ctxLogger logger whose context attributes are propagated to the ledger handle logger
     */
    protected void asyncCreateLedger(BookKeeper bookKeeper, ManagedLedgerConfig config, DigestType digestType,
            CreateCallback cb, Map<String, byte[]> metadata, Logger ctxLogger) {
        CompletableFuture<LedgerHandle> ledgerFutureHook = new CompletableFuture<>();
        Map<String, byte[]> finalMetadata = new HashMap<>();
        finalMetadata.putAll(ledgerMetadata);
        finalMetadata.putAll(metadata);
        if (config.getBookKeeperEnsemblePlacementPolicyClassName() != null
            && config.getBookKeeperEnsemblePlacementPolicyProperties() != null) {
            try {
                finalMetadata.putAll(LedgerMetadataUtils.buildMetadataForPlacementPolicyConfig(
                    config.getBookKeeperEnsemblePlacementPolicyClassName(),
                    config.getBookKeeperEnsemblePlacementPolicyProperties()
                ));
            } catch (EnsemblePlacementPolicyConfig.ParseEnsemblePlacementPolicyConfigException e) {
                log.error().exception(e).log("Serialize the placement configuration failed");
                cb.createComplete(Code.UnexpectedConditionException, null, ledgerFutureHook);
                return;
            }
        }
        createdLedgerCustomMetadata = finalMetadata;
        try {
            bookKeeper.newCreateLedgerOp()
                    .withEnsembleSize(config.getEnsembleSize())
                    .withWriteQuorumSize(config.getWriteQuorumSize())
                    .withAckQuorumSize(config.getAckQuorumSize())
                    .withDigestType(digestType.toApiDigestType())
                    .withPassword(config.getPassword())
                    .withCustomMetadata(finalMetadata)
                    .withLoggerContext(ctxLogger)
                    .withOrderingKey(name)
                    .execute()
                    .whenComplete((writeHandle, ex) -> {
                        if (ex != null) {
                            cb.createComplete(BKException.getExceptionCode(ex), null, ledgerFutureHook);
                        } else {
                            cb.createComplete(Code.OK, (LedgerHandle) writeHandle, ledgerFutureHook);
                        }
                    });
        } catch (Throwable cause) {
            log.error().exception(cause).log("Encountered unexpected error when creating ledger");
            ledgerFutureHook.completeExceptionally(cause);
            cb.createComplete(Code.UnexpectedConditionException, null, ledgerFutureHook);
            return;
        }

        Runnable checkTimeout = () -> {
            if (!ledgerFutureHook.isDone()
                    && ledgerFutureHook.completeExceptionally(new TimeoutException(name + " Create ledger timeout"))) {
                log.debug("Timeout creating ledger");
                cb.createComplete(BKException.Code.TimeoutException, null, ledgerFutureHook);
            } else {
                log.debug("Ledger already created when timeout task is triggered");
            }
        };
        try {
            ScheduledFuture<?> timeoutChecker = scheduledExecutor.schedule(checkTimeout,
                    config.getMetadataOperationsTimeoutSeconds(), TimeUnit.SECONDS);
            ledgerFutureHook.whenComplete((ignore, ex) -> timeoutChecker.cancel(false));
        } catch (RejectedExecutionException rejected) {
            // BookKeeper may still complete the create. Use the timeout hook to discard a late ledger.
            log.debug().exception(rejected).log("Could not schedule ledger creation timeout");
            checkTimeout.run();
        }
    }

    public Clock getClock() {
        return clock;
    }

    /**
     * check if ledger-op task is already completed by timeout-task. If completed then delete the created ledger
     * @return
     */
    @SuppressWarnings("unchecked")
    protected boolean checkAndCompleteLedgerOpTask(int rc, LedgerHandle lh, Object ctx) {
        if (ctx instanceof CompletableFuture) {
            // ledger-creation is already timed out and callback is already completed so, delete this ledger and return.
            if (((CompletableFuture<LedgerHandle>) ctx).complete(lh) || rc == BKException.Code.TimeoutException) {
                return false;
            } else {
                if (rc == BKException.Code.OK && lh != null) {
                    log.warn().attr("ledgerId", lh.getId()).log("Ledger creation timed-out, deleting ledger");
                    // The ledger was just created for this managed ledger or one of its cursors, and nothing references
                    // it. Delete it even if this managed ledger doesn't own the ledgers it lists.
                    FutureUtil.supplySafely(lh::closeAsync).whenComplete((ignore, ex) ->
                            asyncDeleteLedgerWithRetry(new CompletableFuture<>(), lh.getId(),
                                    DEFAULT_LEDGER_DELETE_RETRIES));
                }
                return true;
            }
        }
        return false;
    }

    private void scheduleAddEntryTimeoutTask() {
        if (config.getAddEntryTimeoutSeconds() > 0) {
            long timeoutSec = config.getAddEntryTimeoutSeconds();
            this.timeoutTask = this.scheduledExecutor.scheduleAtFixedRate(
                    catchingAndLoggingThrowables(this::scheduleAddTimeoutCheck), timeoutSec, timeoutSec,
                    TimeUnit.SECONDS);
        }
    }

    /**
     * Runs the add timeout check on the managed ledger executor. The pending adds complete and get recycled on that
     * executor, so checking the head of the queue from the scheduler thread could read a recycled, possibly reused,
     * OpAddEntry. An exception must not escape to the scheduler, or the periodic check would stop for good.
     */
    @VisibleForTesting
    void scheduleAddTimeoutCheck() {
        executor.execute(catchingAndLoggingThrowables(this::checkAddTimeout));
    }

    private void checkAddTimeout() {
        final State state = STATE_UPDATER.get(this);
        if (state == State.Closed
                || state.isFenced()) {
            return;
        }
        long timeoutSec = config.getAddEntryTimeoutSeconds();
        if (timeoutSec < 1) {
            return;
        }
        OpAddEntry opAddEntry = pendingAddEntries.peek();
        if (opAddEntry != null) {
            boolean isTimedOut = opAddEntry.lastInitTime != -1
                    && TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - opAddEntry.lastInitTime) >= timeoutSec;
            if (isTimedOut) {
                if (opAddEntry.trace != null) {
                    opAddEntry.trace.completeWrite(opAddEntry.traceAttempt, System.nanoTime(), "timeout");
                }
                log.warn().attr("ledgerId", opAddEntry.ledger != null ? opAddEntry.ledger.getId() : -1)
                        .attr("entryId", opAddEntry.entryId)
                        .attr("timeoutSec", timeoutSec)
                        .log("Failed to add entry in time-out");
                currentLedgerTimeoutTriggered.set(true);
                opAddEntry.handleAddFailure(opAddEntry.ledger, null);
            }
        }
    }

    @Override
    public long getOffloadedSize() {
        long offloadedSize = 0;
        for (LedgerInfo li : ledgers.values()) {
            if (li.hasOffloadContext() && li.getOffloadContext().isComplete()) {
                offloadedSize += li.getSize();
            }
        }

        return offloadedSize;
    }

    @Override
    public void unfenceForInterceptorException() {
        this.interceptorException = null;
    }

    protected void fenceForInterceptorException(ManagedLedgerException e) {
        this.interceptorException = e;
    }

    @Override
    public long getLastOffloadedLedgerId() {
        return lastOffloadLedgerId;
    }

    @Override
    public long getLastOffloadedSuccessTimestamp() {
        return lastOffloadSuccessTimestamp;
    }

    @Override
    public long getLastOffloadedFailureTimestamp() {
        return lastOffloadFailureTimestamp;
    }

    @Override
    public Map<String, String> getProperties() {
        return new HashMap<>(propertiesMap);
    }

    @Override
    public void setProperty(String key, String value) throws InterruptedException, ManagedLedgerException {
        Map<String, String> map = new HashMap<>();
        map.put(key, value);
        updateProperties(map, false, null);
    }

    @Override
    public void asyncSetProperty(String key, String value, final UpdatePropertiesCallback callback, Object ctx) {
        Map<String, String> map = new HashMap<>();
        map.put(key, value);
        asyncUpdateProperties(map, false, null, callback, ctx);
    }

    @Override
    public void deleteProperty(String key) throws InterruptedException, ManagedLedgerException {
        updateProperties(null, true, key);
    }

    @Override
    public void asyncDeleteProperty(String key, final UpdatePropertiesCallback callback, Object ctx) {
        asyncUpdateProperties(null, true, key, callback, ctx);
    }

    @Override
    public void setProperties(Map<String, String> properties) throws InterruptedException, ManagedLedgerException {
        updateProperties(new HashMap<>(properties), false, null);
    }

    @Override
    public void asyncSetProperties(Map<String, String> properties, final UpdatePropertiesCallback callback,
        Object ctx) {
        asyncUpdateProperties(new HashMap<>(properties), false, null, callback, ctx);
    }

    private void updateProperties(Map<String, String> properties, boolean isDelete,
        String deleteKey) throws InterruptedException, ManagedLedgerException {
        final CountDownLatch latch = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
        }
        final Result result = new Result();
        this.asyncUpdateProperties(properties, isDelete, deleteKey, new UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                latch.countDown();
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                result.exception = exception;
                latch.countDown();
            }
        }, null);

        if (!latch.await(AsyncOperationTimeoutSeconds, TimeUnit.SECONDS)) {
            throw new ManagedLedgerException("Timeout during update managedLedger's properties");
        }

        if (result.exception != null) {
            log.error().exception(result.exception).log("Update managedLedger's properties failed");
            throw result.exception;
        }
    }

    private void asyncUpdateProperties(Map<String, String> properties, boolean isDelete,
        String deleteKey, final UpdatePropertiesCallback callback, Object ctx) {
        if (isDelete && ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY.equals(deleteKey)) {
            // The property marks that the ledgers listed by this managed ledger belong to another managed ledger.
            failPropertiesUpdate(callback, new ManagedLedgerException(
                    "Property " + deleteKey + " cannot be removed"), ctx);
            return;
        }
        boolean metadataLocked = metadataMutex.tryLock();
        State currentState = state;
        if (currentState.isFenced() || currentState == State.Closed) {
            if (metadataLocked) {
                metadataMutex.unlock();
            }
            failPropertiesUpdate(callback, currentState.isFenced() ? new ManagedLedgerFencedException()
                    : new ManagedLedgerAlreadyClosedException("Managed ledger is already closed"), ctx);
            return;
        }
        if (!metadataLocked) {
            // Defer update for later
            try {
                scheduledExecutor.schedule(() -> asyncUpdateProperties(properties, isDelete, deleteKey,
                        callback, ctx), 100, TimeUnit.MILLISECONDS);
            } catch (Throwable t) {
                failPropertiesUpdate(callback, ManagedLedgerException.getManagedLedgerException(t), ctx);
            }
            return;
        }

        final ManagedLedgerInfo managedLedgerInfo;
        final Map<String, String> propertiesSnapshot;
        final Map<String, String> callbackProperties;
        try {
            Map<String, String> updatedProperties = new HashMap<>(propertiesMap);
            if (isDelete) {
                updatedProperties.remove(deleteKey);
            } else {
                updatedProperties.putAll(properties);
            }
            managedLedgerInfo = buildManagedLedgerInfo(ledgers, updatedProperties);
            propertiesSnapshot = new ConcurrentHashMap<>(updatedProperties);
            callbackProperties = new HashMap<>(propertiesSnapshot);
        } catch (Throwable t) {
            metadataMutex.unlock();
            failPropertiesUpdate(callback, ManagedLedgerException.getManagedLedgerException(t), ctx);
            return;
        }

        AtomicBoolean completed = new AtomicBoolean();
        MetaStoreCallback<Void> storeCallback = new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat version) {
                if (!completed.compareAndSet(false, true)) {
                    return;
                }
                ledgersStat = version;
                propertiesMap = propertiesSnapshot;
                metadataMutex.unlock();
                try {
                    callback.updatePropertiesComplete(callbackProperties, ctx);
                } catch (Throwable t) {
                    log.error().exception(t).log("Managed ledger properties callback failed");
                }
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                if (!completed.compareAndSet(false, true)) {
                    return;
                }
                log.error().exception(e).log("Update managedLedger's properties failed");
                try {
                    handleBadVersion(e);
                } finally {
                    metadataMutex.unlock();
                    failPropertiesUpdate(callback, e, ctx);
                }
            }
        };
        try {
            store.asyncUpdateLedgerIds(name, managedLedgerInfo, ledgersStat, storeCallback);
        } catch (Throwable t) {
            storeCallback.operationFailed(t instanceof MetaStoreException e ? e : new MetaStoreException(t));
        }
    }

    private void failPropertiesUpdate(UpdatePropertiesCallback callback, ManagedLedgerException exception, Object ctx) {
        try {
            callback.updatePropertiesFailed(exception, ctx);
        } catch (Throwable t) {
            log.error().exception(t).log("Managed ledger properties callback failed");
        }
    }

    @VisibleForTesting
    public void setEntriesAddedCounter(long count) {
        ENTRIES_ADDED_COUNTER_UPDATER.set(this, count);
    }

    @Override
    public CompletableFuture<Void> asyncTruncate() {
        return asyncTruncate(false);
    }

    // When asyncTruncate is called by asyncDelete, the argument should be true because cursors will not be accessed
    // after the managed ledger is deleted.
    private CompletableFuture<Void> asyncTruncate(boolean ignoreCursorFailure) {

        final List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (ManagedCursor cursor : cursors) {
            final CompletableFuture<Void> future = new CompletableFuture<>();
            cursor.asyncClearBacklog(new AsyncCallbacks.ClearBacklogCallback() {
                @Override
                public void clearBacklogComplete(Object ctx) {
                    future.complete(null);
                }

                @Override
                public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
                    if (ignoreCursorFailure) {
                        log.warn().attr("cursor", cursor.getName()).exception(exception)
                                .log("Failed to clear backlog for cursor");
                        future.complete(null);
                    } else {
                        future.completeExceptionally(exception);
                    }
                }
            }, null);
            futures.add(future);
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        FutureUtil.waitForAll(futures).thenAccept(p -> {
            internalTrimLedgers(true, future);
        }).exceptionally(e -> {
            future.completeExceptionally(e);
            return null;
        });
        return future;
    }

    @Override
    public CompletableFuture<ManagedLedgerInternalStats> getManagedLedgerInternalStats(boolean includeLedgerMetadata) {
        CompletableFuture<ManagedLedgerInternalStats> statFuture = new CompletableFuture<>();
        ManagedLedgerInternalStats stats = new ManagedLedgerInternalStats();

        stats.entriesAddedCounter = this.getEntriesAddedCounter();
        stats.numberOfEntries = this.getNumberOfEntries();
        stats.totalSize = this.getTotalSize();
        stats.currentLedgerEntries = this.getCurrentLedgerEntries();
        stats.currentLedgerSize = this.getCurrentLedgerSize();
        stats.lastLedgerCreatedTimestamp = DateFormatter.format(this.getLastLedgerCreatedTimestamp());
        if (this.getLastLedgerCreationFailureTimestamp() != 0) {
            stats.lastLedgerCreationFailureTimestamp =
                    DateFormatter.format(this.getLastLedgerCreationFailureTimestamp());
        }

        stats.waitingCursorsCount = this.getWaitingCursorsCount();
        stats.pendingAddEntriesCount = this.getPendingAddEntriesCount();

        stats.lastConfirmedEntry = this.getLastConfirmedEntry().toString();
        stats.state = this.getState().toString();

        stats.properties = new HashMap<>(propertiesMap);

        stats.cursors = new HashMap<>();
        this.getCursors().forEach(c -> {
            ManagedCursorImpl cursor = (ManagedCursorImpl) c;
            PersistentTopicInternalStats.CursorStats cs = new PersistentTopicInternalStats.CursorStats();
            cs.markDeletePosition = cursor.getMarkDeletedPosition().toString();
            cs.readPosition = cursor.getReadPosition().toString();
            cs.waitingReadOp = cursor.hasPendingReadRequest();
            cs.pendingReadOps = cursor.getPendingReadOpsCount();
            cs.messagesConsumedCounter = cursor.getMessagesConsumedCounter();
            cs.cursorLedger = cursor.getCursorLedger();
            cs.cursorLedgerLastEntry = cursor.getCursorLedgerLastEntry();
            cs.individuallyDeletedMessages = cursor.getIndividuallyDeletedMessages();
            cs.lastLedgerSwitchTimestamp = DateFormatter.format(cursor.getLastLedgerSwitchTimestamp());
            cs.state = cursor.getState();
            cs.active = cursor.isActive();
            cs.numberOfEntriesSinceFirstNotAckedMessage = cursor.getNumberOfEntriesSinceFirstNotAckedMessage();
            cs.totalNonContiguousDeletedMessagesRange = cursor.getTotalNonContiguousDeletedMessagesRange();
            cs.properties = cursor.getProperties();
            stats.cursors.put(cursor.getName(), cs);
        });

        // make a snapshot of the ledgers infos since we are iterating it twice when metadata is included
        // a list is sufficient since there's no need to lookup by the ledger id
        List<LedgerInfo> ledgersInfos = new ArrayList<>(this.getLedgersInfo().values());

        // add asynchronous metadata retrieval operations to a hashmap
        Map<Long, CompletableFuture<LedgerMetadata>> ledgerMetadataFutures = new HashMap<>();
        if (includeLedgerMetadata) {
            ledgersInfos.forEach(li -> {
                long ledgerId = li.getLedgerId();
                ledgerMetadataFutures.put(ledgerId, this.getLedgerMetadata(ledgerId).exceptionally(throwable -> {
                    log.warn().attr("ledgerId", ledgerId).exception(throwable)
                            .log("Getting metadata for ledger failed");
                    return null;
                }));
            });
        }


        CompletableFuture<Set<BookieId>> bookiesFuture;
        if (includeLedgerMetadata) {
            RegistrationClient registrationClient = bookKeeper.getMetadataClientDriver().getRegistrationClient();
            bookiesFuture = registrationClient.getReadOnlyBookies()
                .thenCombine(registrationClient.getWritableBookies(), (readOnlyBookies, writableBookies) -> {
                    Set<BookieId> bookies = new HashSet<>();
                    bookies.addAll(readOnlyBookies.getValue());
                    bookies.addAll(writableBookies.getValue());
                    return bookies;
                });
        } else {
            bookiesFuture = CompletableFuture.completedFuture(null);
        }

        // wait until metadata has been retrieved
        bookiesFuture.thenCompose(bookies ->
                FutureUtil.waitForAll(ledgerMetadataFutures.values()).thenAccept(__ -> {
                    stats.ledgers = new ArrayList<>();
                    ledgersInfos.forEach(li -> {
                        ManagedLedgerInternalStats.LedgerInfo info = new ManagedLedgerInternalStats.LedgerInfo();
                        info.ledgerId = li.getLedgerId();
                        info.entries = li.getEntries();
                        info.size = li.getSize();
                        info.offloaded = li.hasOffloadContext() && li.getOffloadContext().isComplete();
                        if (includeLedgerMetadata) {
                            // lookup metadata from the hashmap which contains completed async operations
                            LedgerMetadata lm = ledgerMetadataFutures.get(li.getLedgerId()).getNow(null);
                            if (lm == null) {
                                info.metadata = null;
                                info.underReplicated = false;
                            } else {
                                info.metadata = lm.toSafeString();
                                Set<BookieId> ensemble = lm.getAllEnsembles().values().stream()
                                    .flatMap(Collection::stream)
                                    .collect(Collectors.toSet());
                                if (bookies != null) {
                                    info.underReplicated = !bookies.containsAll(ensemble);
                                }
                            }
                        }
                        if (li.getPropertiesCount() > 0) {
                            Map<String, String> properties = new HashMap<>(li.getPropertiesCount());
                            for (int i = 0; i < li.getPropertiesCount(); i++) {
                                KeyValue kv = li.getPropertyAt(i);
                                properties.put(kv.getKey(), kv.getValue());
                            }
                            info.properties = properties;
                        }
                        stats.ledgers.add(info);
                    });
                    statFuture.complete(stats);
                }))
            .exceptionally(e -> {
                statFuture.completeExceptionally(e);
                return null;
            });
        return statFuture;
    }

    public CompletableFuture<Set<BookieId>> getEnsemblesAsync(long ledgerId) {
        LedgerInfo ledgerInfo = ledgers.get(ledgerId);
        if (ledgerInfo != null && ledgerInfo.hasOffloadContext()) {
            return CompletableFuture.completedFuture(Collections.emptySet());
        }

        CompletableFuture<ReadHandle> ledgerHandleFuture;
        LedgerHandle currentLedger = this.currentLedger;
        if (currentLedger != null && ledgerId == currentLedger.getId()) {
            ledgerHandleFuture = CompletableFuture.completedFuture(currentLedger);
        } else {
            ledgerHandleFuture = getLedgerHandle(ledgerId);
        }

        return ledgerHandleFuture.thenCompose(lh -> {
            Set<BookieId> ensembles = new HashSet<>();
            lh.getLedgerMetadata().getAllEnsembles().values().forEach(ensembles::addAll);
            return CompletableFuture.completedFuture(ensembles);
        });
    }

    protected void updateLastLedgerCreatedTimeAndScheduleRolloverTask() {
        this.lastLedgerCreatedTimestamp = clock.millis();
        if (config.getMaximumRolloverTimeMs() > 0) {
            if (checkLedgerRollTask != null && !checkLedgerRollTask.isDone()) {
                // new ledger has been created successfully
                // and the previous checkLedgerRollTask is not done, we could cancel it
                checkLedgerRollTask.cancel(true);
            }
            this.checkLedgerRollTask = this.scheduledExecutor.schedule(
                    this::rollCurrentLedgerIfFull, this.maximumRolloverTimeMs, TimeUnit.MILLISECONDS);
        }
    }

    private void cancelScheduledTasks() {
        if (this.timeoutTask != null) {
            this.timeoutTask.cancel(false);
        }

        if (this.checkLedgerRollTask != null) {
            this.checkLedgerRollTask.cancel(false);
        }
    }

    @Override
    public boolean checkInactiveLedgerAndRollOver() {
        if (factory.isMetadataServiceAvailable()
                && currentLedgerEntries > 0
                && inactiveLedgerRollOverTimeMs > 0
                && System.currentTimeMillis() > (lastAddEntryTimeMs + inactiveLedgerRollOverTimeMs)) {
            if (STATE_UPDATER.compareAndSet(this, State.LedgerOpened, State.ClosingLedger)) {
                log.info().attr("lastAddEntryTimeMs", lastAddEntryTimeMs).log("Closing inactive ledger");
                LedgerHandle currentLedger = this.currentLedger;
                currentLedger.asyncClose((rc, lh, o) -> {
                    checkArgument(currentLedger.getId() == lh.getId(), "ledgerId %s doesn't match with "
                            + "acked ledgerId %s", currentLedger.getId(), lh.getId());

                    if (rc == BKException.Code.OK) {
                        log.debug().attr("ledgerId", lh.getId())
                                .log("Successfully closed ledger, trigger by inactive ledger check");
                    } else {
                        log.warn().attr("ledgerId", lh.getId())
                                .attr("rc", BKException.getMessage(rc))
                                .log("Error when closing ledger, trigger by inactive ledger check");
                    }

                    ledgerClosed(lh);
                    // we do not create ledger here, since topic is inactive for a long time.
                }, null);
                return true;
            }
        }
        return false;
    }


    public void checkCursorsToCacheEntries() {
        if (minBacklogCursorsForCaching < 1 || cacheEvictionByExpectedReadCount) {
            return;
        }
        Iterator<ManagedCursor> it = cursors.iterator();
        Map<ManagedCursorImpl, Long> cursorBacklogMap = new HashMap<>();
        while (it.hasNext()) {
            ManagedCursorImpl cursor = (ManagedCursorImpl) it.next();
            if (cursor.isDurable()) {
                cursorBacklogMap.put(cursor, cursor.getNumberOfEntries());
            }
        }
        int cursorsInSameBacklogRange = 0;
        for (java.util.Map.Entry<ManagedCursorImpl, Long> cursor : cursorBacklogMap.entrySet()) {
            cursorsInSameBacklogRange = 0;
            for (java.util.Map.Entry<ManagedCursorImpl, Long> other : cursorBacklogMap.entrySet()) {
                if (cursor.equals(other)) {
                    continue;
                }
                long backlog = cursor.getValue();
                // if backlog difference is > maxBacklogBetweenCursorsForCaching (eg: 10000) then cached entry might be
                // invalidated by the time so, skip caching such long range messages.
                if (backlog < minBacklogEntriesForCaching) {
                    continue;
                }
                if (Math.abs(backlog - other.getValue()) <= maxBacklogBetweenCursorsForCaching) {
                    cursorsInSameBacklogRange++;
                }
            }
            cursor.getKey().setCacheReadEntry(cursorsInSameBacklogRange >= minBacklogCursorsForCaching);
            log.debug().attr("cacheReadEnabled",
                            cursorsInSameBacklogRange >= minBacklogCursorsForCaching)
                    .attr("cursor", cursor.getKey().getName()).log("Enabling cache read");
        }
    }

    public Position getTheSlowestNonDurationReadPosition() {
        Position theSlowestNonDurableReadPosition = PositionFactory.LATEST;
        for (ManagedCursor cursor : cursors) {
            if (cursor instanceof NonDurableCursorImpl) {
                Position readPosition = cursor.getReadPosition();
                if (readPosition.compareTo(theSlowestNonDurableReadPosition) < 0) {
                    theSlowestNonDurableReadPosition = readPosition;
                }
            }
        }
        return theSlowestNonDurableReadPosition;
    }

    @Override
    public CompletableFuture<Position> getLastDispatchablePosition(final Predicate<Entry> predicate,
                                                                   final Position startPosition) {
        return ManagedLedgerImplUtils
                .asyncGetLastValidPosition(this, predicate, startPosition);
    }

    @Override
    public long getLastAddEntryTime() {
        return lastAddEntryTimeMs;
    }

    @Override
    public long getMetadataCreationTimestamp() {
        return ledgersStat != null ? ledgersStat.getCreationTimestamp() : 0;
    }

    /**
     * Waits for Managed Ledger level pending cache evictions to complete. This doesn't wait for the size or time
     * based evictions to complete. Use the {@link ManagedLedgerFactoryImpl#waitForPendingCacheEvictions()} for that
     * purpose.
     * This is for testing purposes only, so that we can ensure all cache evictions are done before proceeding with
     * further operations.
     */
    @VisibleForTesting
    public void waitForPendingCacheEvictions() {
        try {
            // currently it's sufficient to just submit a no-op task to the executor and wait for its completion.
            executor.submit(() -> {
                // no-op
            }).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    boolean shouldCacheAddedEntry() {
        // Avoid caching entries if no cursor has been created, and once the close removed the entry cache from the
        // factory: an add that completes after that must not fill it again
        return STATE_UPDATER.get(this) != State.Closed && getActiveCursors().shouldCacheAddedEntry();
    }
}
