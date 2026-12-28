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
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.time.Clock;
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
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.IntSupplier;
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
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.Backoff;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.common.util.Retries;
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
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.InvalidCursorPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.LedgerNotExistException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerInterceptException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerTerminatedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetadataNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.ManagedLedgerMXBean;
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
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.bookkeeper.mledger.offload.OffloadUtils;
import org.apache.bookkeeper.mledger.proto.KeyValue;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.NestedPositionInfo;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.mledger.util.CallbackMutex;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.mledger.util.ManagedLedgerImplUtils;
import org.apache.bookkeeper.net.BookieId;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class ManagedLedgerImpl implements ManagedLedger, CreateCallback {
    private static final long MegaByte = 1024 * 1024;

    protected static final int AsyncOperationTimeoutSeconds = 30;

    protected final BookKeeper bookKeeper;
    protected final String name;
    private final Map<String, byte[]> ledgerMetadata;
    protected final BookKeeper.DigestType digestType;
    private final AtomicReference<Position> cacheEvictionPosition = new AtomicReference<>();

    protected ManagedLedgerConfig config;
    protected Map<String, String> propertiesMap;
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

    // contains all cursors, where durable cursors are ordered by mark delete position
    private final ManagedCursorContainer cursors = new ManagedCursorContainerImpl();
    // contains active cursors eligible for caching,
    // ordered by read position (when cacheEvictionByMarkDeletedPosition=false) or by mark delete position
    // (when cacheEvictionByMarkDeletedPosition=true)
    private final ActiveManagedCursorContainer activeCursors;


    // Ever-increasing counter of entries added
    @VisibleForTesting
    static final AtomicLongFieldUpdater<ManagedLedgerImpl> ENTRIES_ADDED_COUNTER_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ManagedLedgerImpl.class, "entriesAddedCounter");
    @SuppressWarnings("unused")
    private volatile long entriesAddedCounter = 0;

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

    // Cursors whose lazy recovery failed: they are recovered again when opened, and until then they block trimming,
    // since their mark-delete position is unknown
    final Set<String> failedLazyRecoveryCursors;

    final EntryCache entryCache;

    private ScheduledFuture<?> timeoutTask;
    private ScheduledFuture<?> checkLedgerRollTask;

    /**
     * This lock is held while the ledgers list or propertiesMap is updated asynchronously on the metadata store.
     * Since we use the store version, we cannot have multiple concurrent updates.
     */
    protected final CallbackMutex metadataMutex = new CallbackMutex();
    protected final CallbackMutex trimmerMutex = new CallbackMutex();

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

    // Guarded by this. State.Terminated rejects writes immediately, but termination is only durable when this
    // future succeeds. A null future with State.Terminated means the terminated position was recovered from metadata.
    private CompletableFuture<Position> terminationFuture;
    // Guarded by this. Set when closing the current ledger to terminate failed: a BookKeeper write handle replays the
    // failure of its first close, so a retry recovers the ledger instead of closing that handle again.
    private boolean terminationLedgerCloseFailed;
    // A terminated ledger never rolls over. Only a read handle retained on reopen or recovery is safe to close
    // after fencing, since closing a write handle can change the ledger metadata.
    private volatile boolean hasTerminationReadHandle;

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

    protected final ExecutorService executor;

    @Getter
    private final ManagedLedgerFactoryImpl factory;

    @Getter
    protected final ManagedLedgerMBeanImpl mbean;
    protected final Clock clock;

    public Executor getExecutor() {
        return executor;
    }

    private static final AtomicLongFieldUpdater<ManagedLedgerImpl> READ_OP_COUNT_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ManagedLedgerImpl.class, "readOpCount");
    private volatile long readOpCount = 0;
    protected static final AtomicLongFieldUpdater<ManagedLedgerImpl> ADD_OP_COUNT_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ManagedLedgerImpl.class, "addOpCount");
    private volatile long addOpCount = 0;

    // last read-operation's callback to check read-timeout on it.
    private volatile ReadEntryCallbackWrapper lastReadCallback = null;
    private static final AtomicReferenceFieldUpdater<ManagedLedgerImpl, ReadEntryCallbackWrapper>
            LAST_READ_CALLBACK_UPDATER = AtomicReferenceFieldUpdater
            .newUpdater(ManagedLedgerImpl.class, ReadEntryCallbackWrapper.class, "lastReadCallback");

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

    public ManagedLedgerImpl(ManagedLedgerFactoryImpl factory, BookKeeper bookKeeper, MetaStore store,
            ManagedLedgerConfig config, OrderedScheduler scheduledExecutor,
            final String name) {
        this(factory, bookKeeper, store, config, scheduledExecutor, name, null);
    }

    public ManagedLedgerImpl(ManagedLedgerFactoryImpl factory, BookKeeper bookKeeper, MetaStore store,
            ManagedLedgerConfig config, OrderedScheduler scheduledExecutor,
            final String name, final Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
        if (config.isCacheEvictionByExpectedReadCount()) {
            activeCursors = new ActiveManagedCursorContainerImpl(
                    config.getContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis());
        } else {
            activeCursors = new ManagedCursorContainerImpl();
        }
        this.factory = factory;
        this.bookKeeper = bookKeeper;
        this.config = config;
        this.store = store;
        this.name = name;
        this.ledgerMetadata = LedgerMetadataUtils.buildBaseManagedLedgerMetadata(name);
        this.digestType = BookKeeper.DigestType.fromApiDigestType(config.getDigestType());
        this.scheduledExecutor = scheduledExecutor;
        this.executor = bookKeeper.getMainWorkerPool().chooseThread(name);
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
        log.info("Opening managed ledger {} (lazyCursorRecovery={}, triggerOffloadOnTopicLoad={})", name,
                config.isLazyCursorRecovery(), config.isTriggerOffloadOnTopicLoad());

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
                    state = State.Terminated;
                    NestedPositionInfo terminatedPosition = mlInfo.getTerminatedPosition();
                    lastConfirmedEntry =
                            PositionFactory.create(terminatedPosition.getLedgerId(), terminatedPosition.getEntryId());
                    log.info("[{}] Recovering managed ledger terminated at {}", name, lastConfirmedEntry);
                }
                for (int i = 0; i < mlInfo.getLedgerInfosCount(); i++) {
                    LedgerInfo ls = mlInfo.getLedgerInfoAt(i);
                    // A shadow managed ledger has already loaded the ledgers of its source. Keep those, because its own
                    // stored copy can still have the entry count from before the source closed the ledger.
                    ledgers.putIfAbsent(ls.getLedgerId(), ls);
                }

                if (mlInfo.getPropertiesCount() > 0) {
                    propertiesMap = new HashMap();
                    for (int i = 0; i < mlInfo.getPropertiesCount(); i++) {
                        KeyValue property = mlInfo.getPropertyAt(i);
                        propertiesMap.put(property.getKey(), property.getValue());
                    }
                }
                migrated = mlInfo.hasTerminatedPosition() && propertiesMap.containsKey(MIGRATION_STATE_PROPERTY);
                if (managedLedgerInterceptor != null) {
                    managedLedgerInterceptor.onManagedLedgerPropertiesInitialize(propertiesMap);
                }

                // Last ledger stat may be zeroed, we must update it
                if (!ledgers.isEmpty()) {
                    final long id = ledgers.lastKey();
                    OpenCallback opencb = (rc, lh, ctx1) -> {
                        executor.execute(() -> {
                            mbean.endDataLedgerOpenOp();
                            if (log.isDebugEnabled()) {
                                log.debug("[{}] Opened ledger {}: {}", name, id, BKException.getMessage(rc));
                            }
                            if (rc == BKException.Code.OK) {
                                boolean retainHandle = State.Terminated.equals(state);
                                if (retainHandle) {
                                    currentLedger = lh;
                                    hasTerminationReadHandle = true;
                                }
                                ledgers.compute(id, (ledgerId, oldInfo) -> {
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
                                if (managedLedgerInterceptor != null) {
                                    FutureUtil.supplySafely(() -> managedLedgerInterceptor
                                            .onManagedLedgerLastLedgerInitialize(name, createLastEntryHandle(lh)))
                                            .whenComplete((ignored, error) -> {
                                                if (!retainHandle) {
                                                    closeReadHandleAsync(lh, log);
                                                }
                                            })
                                            .thenRun(() -> initializeBookKeeper(callback))
                                            .exceptionally(ex -> {
                                                callback.initializeFailed(
                                                        new ManagedLedgerInterceptException(ex.getCause()));
                                                return null;
                                            });
                                } else {
                                    if (!retainHandle) {
                                        closeReadHandleAsync(lh, log);
                                    }
                                    initializeBookKeeper(callback);
                                }
                            } else if (isNoSuchLedgerExistsException(rc)) {
                                log.warn("[{}] Ledger not found: {}", name, id);
                                ledgers.remove(id);
                                initializeBookKeeper(callback);
                            } else {
                                log.error("[{}] Failed to open ledger {}: {}", name, id, BKException.getMessage(rc));
                                callback.initializeFailed(createManagedLedgerException(rc));
                                return;
                            }
                        });
                    };

                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Opening ledger {}", name, id);
                    }
                    mbean.startDataLedgerOpenOp();
                    bookKeeper.asyncOpenLedger(id, digestType, config.getPassword(), opencb, null, true);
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

        scheduleTimeoutTask();
    }

    protected ManagedLedgerInterceptor.LastEntryHandle createLastEntryHandle(LedgerHandle lh) {
        return () -> {
            CompletableFuture<Optional<Entry>> promise = new CompletableFuture<>();
            if (lh.getLastAddConfirmed() >= 0) {
                lh.readAsync(lh.getLastAddConfirmed(), lh.getLastAddConfirmed())
                        .whenComplete((entries, ex) -> {
                            if (ex != null) {
                                promise.completeExceptionally(ex);
                            } else {
                                if (entries != null) {
                                    try {
                                        LedgerEntry ledgerEntry =
                                                entries.getEntry(lh.getLastAddConfirmed());
                                        if (ledgerEntry != null) {
                                            promise.complete(
                                                    Optional.of(EntryImpl.create(ledgerEntry, 0)));
                                        } else {
                                            promise.complete(Optional.empty());
                                        }
                                        entries.close();
                                    } catch (Exception e) {
                                        entries.close();
                                        promise.completeExceptionally(e);
                                    }
                                } else {
                                    promise.complete(Optional.empty());
                                }
                            }
                        });
            } else {
                promise.complete(Optional.empty());
            }
            return promise;
        };
    }

    protected synchronized void initializeBookKeeper(final ManagedLedgerInitializeLedgerCallback callback) {
        if (failInitializationIfAbandoned(callback)) {
            return;
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}] initializing bookkeeper; ledgers {}", name, ledgers);
        }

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
                emptyLedgersToBeDeleted.forEach(ledgerId -> {
                    long timestampOfDeletingEmptyLedgers = System.currentTimeMillis();
                    asyncDeleteLedgerWithConcurrencyLimit(ledgerId, (rc, ctx) -> {
                        log.info("[{}] Deleted empty ledger ledgerId={} rc={} cost={} ms", name, ledgerId, rc,
                                System.currentTimeMillis() - timestampOfDeletingEmptyLedgers);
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
                        if (error != null && log.isDebugEnabled()) {
                            log.debug("[{}] Failed to close an unpublished ledger after initialization", name,
                                    error);
                        }
                        mbean.startDataLedgerDeleteOp();
                        asyncDeleteLedgerWithConcurrencyLimit(unpublishedLedger.getId(), (rc, ctx) -> {
                            mbean.endDataLedgerDeleteOp();
                            if (rc != BKException.Code.OK && log.isDebugEnabled()) {
                                log.debug("[{}] Failed to delete an unpublished ledger {} after initialization: {}",
                                        name, unpublishedLedger.getId(), BKException.getMessage(rc));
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
                    log.error("[{}] Error creating ledger rc={} {}", name, rc, BKException.getMessage(rc));
                    callback.initializeFailed(createManagedLedgerException(rc));
                    return;
                }

                log.info("[{}] Created ledger {} after closed {}, cost {} ms", name, lh.getId(),
                        currentLedger == null ? "null" : currentLedger.getId(),
                        System.currentTimeMillis() - startTimeOfCreateLedger);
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
        }, ledgerMetadata);
    }

    protected void initializeCursors(final ManagedLedgerInitializeLedgerCallback callback) {
        if (failInitializationIfAbandoned(callback)) {
            return;
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}] initializing cursors", name);
        }
        store.getCursors(name, new MetaStoreCallback<List<String>>() {
            @Override
            public void operationComplete(List<String> consumers, Stat s) {
                // Load existing cursors
                final AtomicInteger cursorCount = new AtomicInteger(consumers.size());
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Found {} cursors", name, consumers.size());
                }

                if (consumers.isEmpty()) {
                    callback.initializeComplete();
                    return;
                }

                if (!ManagedLedgerImpl.this.config.isLazyCursorRecovery()) {
                    log.debug("[{}] Loading cursors", name);

                    for (final String cursorName : consumers) {
                        final long timestampStartRecoverCursor = System.currentTimeMillis();
                        log.info("[{}] Loading cursor {}", name, cursorName);
                        final ManagedCursorImpl cursor;
                        cursor = createCursor(ManagedLedgerImpl.this.bookKeeper, cursorName);

                        cursor.recover(new VoidCallback() {
                            @Override
                            public void operationComplete() {
                                log.info("[{}] Recovery for cursor {} completed. pos={} -- todo={}, cost {} ms", name,
                                        cursorName, cursor.getMarkDeletedPosition(), cursorCount.get() - 1,
                                        System.currentTimeMillis() - timestampStartRecoverCursor);
                                if (!tryRegisterRecoveredCursor(cursor)) {
                                    cursor.closeReadOnlyCursorLedger();
                                    if (cursorCount.getAndSet(-1) > 0) {
                                        callback.initializeFailed(
                                                new ManagedLedgerAlreadyClosedException("Managed ledger is closed"));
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
                                log.warn("[{}] Recovery for cursor {} failed, cost {} ms", name, cursorName,
                                        System.currentTimeMillis() - timestampStartRecoverCursor, exception);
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
                log.warn("[{}] Failed to get the cursors list", name, e);
                callback.initializeFailed(new ManagedLedgerException(e));
            }
        });
    }

    private synchronized CompletableFuture<ManagedCursor> recoverCursorLazily(String cursorName) {
        if (log.isDebugEnabled()) {
            log.debug("[{}] Recovering cursor {} lazily", name, cursorName);
        }
        final ManagedCursorImpl cursor = createCursor(bookKeeper, cursorName);
        final long timestampStartRecoverCursor = System.currentTimeMillis();
        CompletableFuture<ManagedCursor> cursorRecoveryFuture = new CompletableFuture<>();
        uninitializedCursors.put(cursorName, cursorRecoveryFuture);

        cursor.recover(new VoidCallback() {
            @Override
            public void operationComplete() {
                log.info("[{}] Lazy recovery for cursor {} completed. pos={}, cost {} ms",
                        name, cursorName, cursor.getMarkDeletedPosition(),
                        System.currentTimeMillis() - timestampStartRecoverCursor);
                synchronized (ManagedLedgerImpl.this) {
                    failedLazyRecoveryCursors.remove(cursorName);
                    if (tryRegisterRecoveredCursor(cursor)) {
                        uninitializedCursors.remove(cursorName).complete(cursor);
                        return;
                    }
                    uninitializedCursors.remove(cursorName);
                }
                // Close has already taken responsibility for the registered cursors. Only release the
                // local read handle here, since a new owner may already be recovering this cursor.
                cursor.closeReadOnlyCursorLedger();
                cursorRecoveryFuture.completeExceptionally(
                        new ManagedLedgerAlreadyClosedException("Managed ledger is closed"));
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                log.warn("[{}] Lazy recovery for cursor {} failed, cost {} ms", name, cursorName,
                        System.currentTimeMillis() - timestampStartRecoverCursor, exception);
                synchronized (ManagedLedgerImpl.this) {
                    failedLazyRecoveryCursors.add(cursorName);
                    uninitializedCursors.remove(cursorName).completeExceptionally(exception);
                }
            }
        });
        return cursorRecoveryFuture;
    }

    private synchronized boolean tryRegisterRecoveredCursor(ManagedCursorImpl cursor) {
        // Serialize registration with the transition to Closed in asyncClose.
        if (state == State.Closed) {
            return false;
        }
        cursor.setActive();
        addCursor(cursor);
        return true;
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
            log.error("[{}] Error adding entry", name, result.status);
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
        if (log.isDebugEnabled()) {
            log.debug("[{}] asyncAddEntry size={} state={}", name, buffer.readableBytes(), state);
        }

        // retain buffer in this thread
        buffer.retain();

        // Jump to specific thread to avoid contention from writers writing from different threads
        PublishTrace trace = PublishTrace.from(ctx);
        long enqueued = PublishTrace.now(trace);
        executor.execute(() -> {
            PublishTrace.finish(trace, Stage.ML_QUEUE, enqueued);
            OpAddEntry addOperation = OpAddEntry.createNoRetainBuffer(this, buffer, numberOfMessages, callback, ctx,
                    currentLedgerTimeoutTriggered);
            internalAsyncAddEntry(addOperation);
        });
    }

    protected synchronized void internalAsyncAddEntry(OpAddEntry addOperation) {
        if (!beforeAddEntry(addOperation)) {
            return;
        }
        final State state = STATE_UPDATER.get(this);
        if (state.isFenced()) {
            addOperation.failed(new ManagedLedgerFencedException());
            return;
        } else if (state == State.Terminated) {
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Queue addEntry request", name);
            }
            if (State.CreatingLedger == state) {
                long elapsedMs = System.currentTimeMillis() - this.lastLedgerCreationInitiationTimestamp;
                if (elapsedMs > TimeUnit.SECONDS.toMillis(2 * config.getMetadataOperationsTimeoutSeconds())) {
                    log.info("[{}] Ledger creation was initiated {} ms ago but it never completed and creation timeout"
                        + " task didn't kick in as well. Force to fail the create ledger operation.", name, elapsedMs);
                    this.createComplete(Code.TimeoutException, null, null);
                }
            }
        } else if (state == State.ClosedLedger) {
            // No ledger and no pending operations. Create a new ledger
            if (STATE_UPDATER.compareAndSet(this, State.ClosedLedger, State.CreatingLedger)) {
                log.info("[{}] Creating a new ledger", name);
                this.lastLedgerCreationInitiationTimestamp = System.currentTimeMillis();
                mbean.startDataLedgerCreateOp();
                asyncCreateLedger(bookKeeper, config, digestType, newLedgerCreationCallback(), Collections.emptyMap());
            }
        } else {
            checkArgument(state == State.LedgerOpened, "ledger=%s is not opened", state);

            // Write into lastLedger
            addOperation.setLedger(currentLedger);
            addOperation.setTimeoutTriggered(currentLedgerTimeoutTriggered);

            ++currentLedgerEntries;
            currentLedgerSize += addOperation.data.readableBytes();

            if (log.isDebugEnabled()) {
                log.debug("[{}] Write into current ledger lh={} entries={}", name, currentLedger.getId(),
                        currentLedgerEntries);
            }

            if (currentLedgerIsFull()) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Closing current ledger lh={}", name, currentLedger.getId());
                }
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
            log.error("[{}] Failed to intercept adding an entry to bookie.", name, e);
            return false;
        }
    }

    @Override
    public void readyToCreateNewLedger() {
       // only set transition state to ClosedLedger if current state is WriteFailed
       if (STATE_UPDATER.compareAndSet(this, State.WriteFailed, State.ClosedLedger)){
           log.info("[{}] Managed ledger is now ready to accept writes again", name);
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
            log.error("Error adding entry", result.exception);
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
        ManagedCursor cachedCursor = cursors.get(cursorName);
        if (cachedCursor != null) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Cursor was already created {}", name, cachedCursor);
            }
            callback.openCursorComplete(cachedCursor, ctx);
            return;
        }

        if (verifyOwnership && mlOwnershipChecker != null) {
            FutureUtil.supplySafely(mlOwnershipChecker).whenComplete((owned, error) -> {
                if (error != null) {
                    callback.openCursorFailed(ManagedLedgerException.getManagedLedgerException(
                            FutureUtil.unwrapCompletionException(error)), ctx);
                    return;
                }
                if (!Boolean.TRUE.equals(owned)) {
                    callback.openCursorFailed(new ManagedLedgerFencedException(
                            "Managed ledger " + name + " is not owned by this broker"), ctx);
                    return;
                }
                asyncOpenCursor(cursorName, initialPosition, properties, cursorProperties, callback, ctx, false);
            });
            return;
        }

        // Create a new one and persist it
        if (log.isDebugEnabled()) {
            log.debug("[{}] Creating new cursor: {}", name, cursorName);
        }
        final ManagedCursorImpl cursor = createCursor(bookKeeper, cursorName);
        CompletableFuture<ManagedCursor> cursorFuture = new CompletableFuture<>();
        uninitializedCursors.put(cursorName, cursorFuture);
        long startTimeInit = System.currentTimeMillis();
        AtomicBoolean initializationCallbackEntered = new AtomicBoolean();
        VoidCallback initializationCallback = new VoidCallback() {
            @Override
            public void operationComplete() {
                synchronized (ManagedLedgerImpl.this) {
                    if (uninitializedCursors.get(cursorName) != cursorFuture || cursorFuture.isDone()) {
                        return;
                    }
                    initializationCallbackEntered.set(true);
                    log.info("[{}] Opened new cursor: {}, cost {} ms", name, cursor,
                            System.currentTimeMillis() - startTimeInit);
                    cursor.setActive();
                    if (!cursor.isRecoveredFromExistingCursor()) {
                        // Update the ack position, ignoring entries written while the cursor was being created.
                        cursor.initializeCursorPosition(InitialPosition.Earliest == initialPosition
                                ? getFirstPositionAndCounter() : getLastPositionAndCounter());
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
                log.warn("[{}] Failed to open cursor: {}", name, cursor);
                cursorFuture.completeExceptionally(exception);
                callback.openCursorFailed(exception, ctx);
            }
        };
        try {
            Position position = InitialPosition.Earliest == initialPosition ? getFirstPosition() : getLastPosition();
            cursor.initialize(position, properties, cursorProperties, initializationCallback);
        } catch (Throwable error) {
            if (initializationCallbackEntered.get()) {
                // Do not reinterpret a callback or post-persistence initialization error as a new failed open.
                throw error;
            }
            initializationCallback.operationFailed(ManagedLedgerException.getManagedLedgerException(error));
        }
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
                log.warn("[{}] Failed to close non-durable cursor {}", name, consumerName, e);
            }
            cursors.removeCursor(consumerName);
            callback.deleteCursorComplete(ctx);
            return;
        }

        // If the cursor is active, we need to deactivate it first
        cursor.setInactive();
        // Set the state to deleting (which is a closed state) to avoid any new writes
        ManagedCursorImpl.State beforeChangingState = cursor.changeStateToDeletingIfNotDeleted();
        if (beforeChangingState.isDeletingOrDeleted()) {
            // A cursor stays listed until its delete in progress completes, such as the delete of a subscription that
            // two clients unsubscribe at the same time: complete with that delete
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Cursor is already being deleted", name, consumerName);
            }
            deletingCursors.get(consumerName).whenComplete((__, ex) -> {
                if (ex == null) {
                    callback.deleteCursorComplete(ctx);
                } else {
                    callback.deleteCursorFailed(ManagedLedgerException
                            .getManagedLedgerException(FutureUtil.unwrapCompletionException(ex)), ctx);
                }
            });
            return;
        }
        CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
        deletingCursors.put(consumerName, deleteFuture);

        // First remove the consumer form the MetaStore. If this operation succeeds and the next one (removing the
        // ledger from BK) don't, we end up having a loose ledger leaked but the state will be consistent.
        store.asyncRemoveCursor(ManagedLedgerImpl.this.name, consumerName, new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat stat) {
                cursor.asyncDeleteCursorLedger();
                cursors.removeCursor(consumerName);
                synchronized (ManagedLedgerImpl.this) {
                    deletingCursors.remove(consumerName, deleteFuture);
                }

                trimConsumedLedgersInBackground();

                log.info("[{}] [{}] Deleted cursor", name, consumerName);
                callback.deleteCursorComplete(ctx);
                deleteFuture.complete(null);
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                cursor.failPendingMarkDeletesOnDelete("Cursor deletion failed");
                boolean reopened = cursor.reopenAfterFailedDeletion(beforeChangingState);
                synchronized (ManagedLedgerImpl.this) {
                    deletingCursors.remove(consumerName, deleteFuture);
                }
                if (!reopened) {
                    // Unload skips normal cursor cleanup in the DeletingFailed state.
                    cursor.closeReadOnlyCursorLedger();
                }
                callback.deleteCursorFailed(e, ctx);
                deleteFuture.completeExceptionally(e);
            }

        });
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
            log.error("Deleting cursor", result.exception);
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

    private ManagedCursor getCachedNonDurableCursor(String cursorName) {
        ManagedCursor cachedCursor = cursors.get(cursorName);
        if (cachedCursor != null) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Cursor was already created {}", name, cachedCursor);
            }
            return cachedCursor;
        }
        return null;
    }

    @Override
    public ManagedCursor newNonDurableCursor(Position startCursorPosition, String cursorName,
                                             InitialPosition initialPosition, boolean isReadCompacted)
            throws ManagedLedgerException {
        Objects.requireNonNull(cursorName, "cursor name can't be null");
        checkManagedLedgerIsOpen();
        checkFenced();

        ManagedCursor cachedNonDurableCursor = getCachedNonDurableCursor(cursorName);
        if (cachedNonDurableCursor != null) {
            return cachedNonDurableCursor;
        }

        // The backlog of a non-durable cursor could be incorrect if the cursor is created before `internalTrimLedgers`
        // and added to the managed ledger after `internalTrimLedgers`.
        // For more details, see https://github.com/apache/pulsar/pull/23951.
        synchronized (this) {
            checkManagedLedgerIsOpen();
            checkFenced();
            cachedNonDurableCursor = getCachedNonDurableCursor(cursorName);
            if (cachedNonDurableCursor != null) {
                return cachedNonDurableCursor;
            }

            NonDurableCursorImpl cursor = new NonDurableCursorImpl(bookKeeper, this, cursorName,
                    startCursorPosition, initialPosition, isReadCompacted);
            cursor.setActive();
            log.info("[{}] Opened new cursor: {}", name, cursor);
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
                    log.error("Error deserializing message for message position {}", nextPos, e);
                    future.completeExceptionally(e);
                } finally {
                    entry.release();
                }
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                log.error("Error read entry for position {}", nextPos, exception);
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
            } else if (pos.getLedgerId() == currentLedger.getId()) {
                return sizeAfter - consumedLedgerSize(currentLedgerSize, currentLedgerEntries, pos.getEntryId());
            } else {
                return sizeAfter - consumedLedgerSize(ledgerInfo.getSize(), ledgerInfo.getEntries(), pos.getEntryId());
            }
        }
    }

    private long consumedLedgerSize(long ledgerSize, long ledgerEntries, long consumedEntries) {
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
        propertiesMap.put(MIGRATION_STATE_PROPERTY, Boolean.TRUE.toString());
        CompletableFuture<Position> result = new CompletableFuture<>();
        asyncTerminate(new TerminateCallback() {

            @Override
            public void terminateComplete(Position lastCommittedPosition, Object ctx) {
                migrated = true;
                log.info("[{}] topic successfully terminated and migrated at {}", name, lastCommittedPosition);
                result.complete(lastCommittedPosition);
            }

            @Override
            public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                log.info("[{}] topic failed to terminate and migrate ", name, exception);
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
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
        synchronized (this) {
            if (state.isFenced()) {
                result = CompletableFuture.failedFuture(new ManagedLedgerFencedException());
            } else if (state == State.Terminated && terminationFuture == null) {
                // The terminated position was recovered from metadata, so no persistence is in flight.
                result = CompletableFuture.completedFuture(lastConfirmedEntry);
            } else if (terminationFuture != null && !terminationFuture.isCompletedExceptionally()) {
                result = terminationFuture;
            } else {
                // A failed attempt can be retried, but keep rejecting writes while closing and persisting again.
                result = terminationFuture = new CompletableFuture<>();
                state = State.Terminated;
                ledgerToClose = currentLedger;
                recoverLedger = terminationLedgerCloseFailed;
            }
        }
        result.whenComplete((position, error) -> {
            if (error != null) {
                callback.terminateFailed(ManagedLedgerException.getManagedLedgerException(error), ctx);
            } else {
                callback.terminateComplete(position, ctx);
            }
        });
        if (ledgerToClose == null) {
            return;
        }

        log.info("[{}] Terminating managed ledger", name);
        LedgerHandle lh = ledgerToClose;
        if (recoverLedger) {
            recoverLedgerToTerminate(lh, result);
            return;
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}] Closing current writing ledger {}", name, lh.getId());
        }

        mbean.startDataLedgerCloseOp();
        lh.asyncClose((rc, lh1, ctx1) -> {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Close complete for ledger {}: rc = {}", name, lh.getId(), rc);
            }
            mbean.endDataLedgerCloseOp();
            if (rc != BKException.Code.OK) {
                synchronized (ManagedLedgerImpl.this) {
                    terminationLedgerCloseFailed = true;
                }
                result.completeExceptionally(createManagedLedgerException(rc));
            } else {
                lastConfirmedEntry = PositionFactory.create(lh.getId(), lh.getLastAddConfirmed());
                storeTerminatedPosition(result);
            }
        }, null);
    }

    /**
     * Recovers the current ledger after its close failed while terminating. The write handle would only replay that
     * failure, while opening the ledger with recovery fences it and closes its metadata. Like for a terminated managed
     * ledger reopened from its metadata, the recovered handle becomes the current ledger, so that closing the managed
     * ledger does not replay the failed close either.
     */
    private void recoverLedgerToTerminate(LedgerHandle failedLedger, CompletableFuture<Position> result) {
        long ledgerId = failedLedger.getId();
        log.info("[{}] Recovering the current ledger {}, whose close failed while terminating", name, ledgerId);
        OpenCallback opencb = (rc, recovered, ignoredCtx) -> {
            if (rc != BKException.Code.OK) {
                log.warn("[{}] Failed to recover the current ledger {} while terminating: {}", name, ledgerId,
                        BKException.getMessage(rc));
                result.completeExceptionally(createManagedLedgerException(rc));
                return;
            }
            boolean adopted = false;
            synchronized (ManagedLedgerImpl.this) {
                if (state == State.Terminated) {
                    adopted = true;
                    currentLedger = recovered;
                    hasTerminationReadHandle = true;
                    terminationLedgerCloseFailed = false;
                    lastConfirmedEntry = PositionFactory.create(ledgerId, recovered.getLastAddConfirmed());
                }
            }
            if (!adopted) {
                // Closed or fenced meanwhile, which storing the terminated position reports
                recovered.closeAsync().whenComplete((ignore, e) -> {
                    if (e != null && log.isDebugEnabled()) {
                        log.debug("[{}] Error when closing the recovered handle of the current ledger {}: {}", name,
                                ledgerId, e.getMessage());
                    }
                });
            }
            storeTerminatedPosition(result);
        };
        bookKeeper.asyncOpenLedger(ledgerId, digestType, config.getPassword(), opencb, null, true);
    }

    /**
     * Stores the terminated position in the metadata, once no other update of the ledgers list is in flight. The
     * terminate does not wait for a ledger rollover in progress, so its update has to be serialized with the one of
     * the rollover through the metadata mutex, or one of the two fails on the expected version and fences the managed
     * ledger.
     */
    private void storeTerminatedPosition(CompletableFuture<Position> result) {
        ManagedLedgerException failure = null;
        ManagedLedgerInfo terminatedInfo = null;
        Stat version = null;
        synchronized (this) {
            if (state != State.Terminated) {
                // Closed or fenced while waiting for the metadata mutex
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Not storing the terminated position, state={}", name, state);
                }
                failure = state.isFenced() ? new ManagedLedgerFencedException()
                        : new ManagedLedgerAlreadyClosedException("Managed ledger was closed while terminating");
            } else if (metadataMutex.tryLock()) {
                terminatedInfo = getManagedLedgerInfo();
                version = ledgersStat;
            }
        }
        if (failure != null) {
            result.completeExceptionally(failure);
            return;
        }
        if (terminatedInfo == null) {
            // Wait for the other update to complete: its callback brings the ledgers list and its version up to date
            scheduledExecutor.schedule(() -> storeTerminatedPosition(result), 100, TimeUnit.MILLISECONDS);
            return;
        }

        store.asyncUpdateLedgerIds(name, terminatedInfo, version, new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void ignored, Stat stat) {
                ledgersStat = stat;
                metadataMutex.unlock();
                log.info("[{}] Terminated managed ledger at {}", name, lastConfirmedEntry);
                result.complete(lastConfirmedEntry);
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                metadataMutex.unlock();
                log.error("[{}] Failed to terminate managed ledger: {}", name, e.getMessage());
                handleBadVersion(e);
                result.completeExceptionally(new ManagedLedgerException(e));
            }
        });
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
            log.error("[{}] Error terminating managed ledger", name, result.exception);
            throw result.exception;
        }

        return result.lastPosition;
    }

    @Override
    public boolean isTerminated() {
        return state == State.Terminated;
    }

    @Override
    public boolean isMigrated() {
        return migrated;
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
            log.error("[{}] Error closing managed ledger", name, result.exception);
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
            if (hasTerminationReadHandle) {
                closeReadHandleAsync(currentLedger, log);
            }
            callback.closeFailed(new ManagedLedgerFencedException(), ctx);
            return;
        } else if (state == State.Closed) {
            if (closeResult.isDone()) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Ignoring request to close a closed managed ledger", name);
                }
                callback.closeComplete(ctx);
            } else {
                // The close in progress still completes or fails the pending adds: report its result, and not before it
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Joining the close in progress of the managed ledger", name);
                }
                notifyCloseResult(closeResult, callback, ctx);
            }
            return;
        }

        log.info("[{}] Closing managed ledger", name);

        Futures.CloseFuture result = new Futures.CloseFuture();
        closeResult = result;
        notifyCloseResult(result, callback, ctx);
        factory.close(this);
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

        if (log.isDebugEnabled()) {
            log.debug("[{}] Closing current writing ledger {}", name, lh.getId());
        }

        mbean.startDataLedgerCloseOp();
        try {
            lh.asyncClose((rc, lh1, ctx1) -> {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Close complete for ledger {}: rc = {}", name, lh.getId(), rc);
                }
                finishCloseAfterLedgerClose(result,
                        rc != BKException.Code.OK ? createManagedLedgerException(rc) : null);
            }, null);
        } catch (RejectedExecutionException e) {
            // The BookKeeper client is shut down. It failed the adds in flight on this thread, and the executor
            // rejected the handling of such a failure before BookKeeper called the callback of the close
            if (log.isDebugEnabled()) {
                log.debug("[{}] BookKeeper rejected the close of the ledger {}", name, lh.getId(), e);
            }
            finishCloseAfterLedgerClose(result, ManagedLedgerException.getManagedLedgerException(e));
        }
    }

    private void finishCloseAfterLedgerClose(Futures.CloseFuture result, ManagedLedgerException ledgerCloseFailure) {
        mbean.endDataLedgerCloseOp();
        failPendingAddsThenFinishClose(() -> {
            // Release the read handles even if the current ledger failed to close, as nothing would release them later
            invalidateAllReadHandles();
            if (ledgerCloseFailure != null) {
                // Graceful cursor close is skipped on this path. Release local recovered handles without
                // writing cursor metadata or deleting ledgers.
                for (ManagedCursor cursor : cursors) {
                    if (cursor instanceof ManagedCursorImpl managedCursor) {
                        managedCursor.closeReadOnlyCursorLedger();
                    }
                }
                result.closeFailed(ledgerCloseFailure, null);
                return;
            }

            closeAllCursors(result, null);
        });
    }

    /**
     * Fails the adds that are still pending when the managed ledger closes, and then finishes the close. The caller
     * has closed the current ledger, if there is one, so BookKeeper has answered every add of it. This runs on the
     * managed ledger executor unless the executor is shut down: the adds that BookKeeper acknowledged complete first,
     * and nothing takes an add out of the queue while {@link OpAddEntry#run()} completes the one at its head. An add
     * that filled its ledger before the close is not in the queue. The adds behind it are failed, and the close
     * finishes, when that add got its callback.
     */
    private void failPendingAddsThenFinishClose(Runnable finishClose) {
        Runnable failPendingAdds = () -> {
            clearPendingAddEntries(new ManagedLedgerAlreadyClosedException("Managed ledger is closed"));
            finishClose.run();
        };
        executeOrRunIfRejected(() -> {
            CompletableFuture<Void> addsClosingTheirLedger = this.addsClosingTheirLedger;
            if (addsClosingTheirLedger.isDone()) {
                failPendingAdds.run();
            } else {
                // The add gets its callback on a BookKeeper thread. Go back to the executor, where the adds are queued,
                // so that no add is queued after the queue was drained
                addsClosingTheirLedger.thenRun(() -> executeOrRunIfRejected(failPendingAdds));
            }
        });
    }

    private void executeOrRunIfRejected(Runnable task) {
        try {
            executor.execute(task);
        } catch (RejectedExecutionException e) {
            task.run();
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

    private static void notifyCloseResult(CompletableFuture<Void> result, CloseCallback callback, Object ctx) {
        result.whenComplete((ignore, e) -> {
            if (e != null) {
                callback.closeFailed(ManagedLedgerException.getManagedLedgerException(e), ctx);
            } else {
                callback.closeComplete(ctx);
            }
        });
    }

    private void closeAllCursors(CloseCallback callback, final Object ctx) {
        // Close all cursors in parallel
        List<CompletableFuture<Void>> futures = new ArrayList();
        for (ManagedCursor cursor : cursors) {
            Futures.CloseFuture closeFuture = new Futures.CloseFuture();
            cursor.asyncClose(closeFuture, null);
            futures.add(closeFuture);
        }

        Futures.waitForAll(futures)
                .thenRun(() -> callback.closeComplete(ctx))
                .exceptionally(exception -> {
            callback.closeFailed(ManagedLedgerException.getManagedLedgerException(exception.getCause()), ctx);
            return null;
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
                log.warn("[{}] ledger create completed after the managed ledger is closed rc={} ledger={},"
                        + " deleting the ledger", name, rc, lh != null ? lh.getId() : -1);
                // The ledger was not added to the ledgers list, so nothing else would delete it
                discardUnpublishedLedger(lh);
            }
            return;
        }

        if (log.isDebugEnabled()) {
            log.debug("[{}] createComplete rc={} ledger={}", name, rc, lh != null ? lh.getId() : -1);
        }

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
            log.error("[{}] Error creating ledger rc={} {}", name, rc, BKException.getMessage(rc));
            ManagedLedgerException status = createManagedLedgerException(rc);
            // The creation is over: if it was failed by force, its ledger may still be created later, and must not be
            // used then
            ledgerCreationGeneration++;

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
            log.info("[{}] Created new ledger {}", name, lh.getId());
            LedgerInfo newLedger = new LedgerInfo().setLedgerId(lh.getId()).setTimestamp(0);
            final AtomicBoolean callbackCompleted = new AtomicBoolean();
            final MetaStoreCallback<Void> cb = new MetaStoreCallback<Void>() {
                @Override
                public void operationComplete(Void v, Stat stat) {
                    if (!callbackCompleted.compareAndSet(false, true)) {
                        return;
                    }
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Updating of ledgers list after create complete. version={}", name, stat);
                    }
                    ledgersStat = stat;
                    synchronized (ManagedLedgerImpl.this) {
                        try {
                            State state = STATE_UPDATER.get(ManagedLedgerImpl.this);
                            if (state == State.Closed || state.isFenced()) {
                                if (log.isDebugEnabled()) {
                                    log.debug("[{}] Skip ledger update after create complete, ledger is closed"
                                            + " or fenced", name);
                                }
                                lh.closeAsync().exceptionally(e -> {
                                    if (e != null) {
                                        log.error("[{}] Failed to close ledger {}: {}", name, lh.getId(),
                                                e.getMessage());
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
                    log.warn("[{}] Error updating meta data with the new list of ledgers: {}", name, e.getMessage());
                    try {
                        handleBadVersion(e);
                    } catch (Throwable t) {
                        log.error("[{}] Failed to fence the managed ledger", name, t);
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
            log.warn("[{}] Ledger {} created after its creation was given up on, deleting it", name, lh.getId());
            lh.closeAsync().whenComplete((ignore, ex) -> asyncDeleteLedger(lh.getId(), DEFAULT_LEDGER_DELETE_RETRIES));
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
        log.info("[{}] Managed ledger was terminated during the ledger rollover, failing the pending adds."
                + " ledgerId={}", name, lh != null ? lh.getId() : -1);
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
                log.warn("[{}] Failed to delete rollover ledger {}", name, lh.getId(), error);
            }
        });
    }

    private void discardUnpublishedLedger(LedgerHandle lh) {
        FutureUtil.supplySafely(lh::closeAsync).whenComplete((ignored, error) -> {
            if (error != null) {
                log.warn("[{}] Failed to close rollover ledger {}", name, lh.getId(), error);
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
                log.warn("[{}] Failed to defer rollover for ledger {}", name, lh.getId(), e);
                discardUnpublishedLedger(lh);
                failRollover(generation, ManagedLedgerException.getManagedLedgerException(e));
            }
            return;
        }

        try {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Updating ledgers ids with new ledger. version={}", name, ledgersStat);
            }
            ManagedLedgerInfo mlInfo = getManagedLedgerInfo(newLedger);
            store.asyncUpdateLedgerIds(name, mlInfo, ledgersStat, callback);
        } catch (Throwable t) {
            log.warn("[{}] Failed to initiate ledgers list update after rollover for ledger {}", name, lh.getId(), t);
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
            asyncDeleteLedgerWithConcurrencyLimit(originalCurrentLedger.getId(), (rc, ctx) -> {
                mbean.endDataLedgerDeleteOp();
                log.info("[{}] Delete complete for empty ledger {}. rc={}", name, originalCurrentLedger.getId(), rc);
            }, null);
        }
        updateLastLedgerCreatedTimeAndScheduleRolloverTask();

        if (log.isDebugEnabled()) {
            log.debug("[{}] Resending {} pending messages", name, pendingAddEntries.size());
        }

        createNewOpAddEntryForNewLedger();

        // Process all the pending addEntry requests
        for (OpAddEntry op : pendingAddEntries) {
            ++currentLedgerEntries;
            currentLedgerSize += op.data.readableBytes();

            if (log.isDebugEnabled()) {
                log.debug("[{}] Sending {}", name, op);
            }

            if (currentLedgerIsFull()) {
                STATE_UPDATER.set(this, State.ClosingLedger);
                op.setCloseWhenDone(true);
                op.initiateAfterOpen(opened);
                if (STATE_UPDATER.get(this) == State.LedgerOpened) {
                    // The add failed before it was written and left the ledger open: go on with the next add
                    continue;
                }
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Stop writing into ledger {} queue={}", name, currentLedger.getId(),
                            pendingAddEntries.size());
                }
                break;
            } else {
                op.initiateAfterOpen(opened);
            }
        }
    }

    synchronized void addEntryFailedDueToConcurrentlyModified(final LedgerHandle currentLedger, int errorCode) {
        // The method "addEntryFailedDueToConcurrentlyModified" will be triggered for a certain ledger at most once.
        if (ledgerRecheckInProgress.getLeft() == currentLedger.getId()) {
            return;
        }
        ledgerRecheckInProgress = new ImmutablePair<>(currentLedger.getId(), new CompletableFuture<>());
        bookKeeper.asyncOpenLedger(currentLedger.getId(), digestType, config.getPassword(), (rc, lh, ctx) -> {
            ledgerRecheckInProgress.getRight().complete(rc);
            if (rc == Code.OK) {
                log.info("[{}] Successfully opened ledger {} to check the last add confirmed position when the ledger"
                        + " was concurrently modified(the ledger may be closed by auto-replication)."
                        + " The last add confirmed position in memory is {}, and the value"
                        + " stored in metadata store is {}.", name, lh.getId(), currentLedger.getLastAddConfirmed(),
                        lh.getLastAddConfirmed());
                ledgerClosed(currentLedger, lh.getLastAddConfirmed());
                // Close the abandoned write handle, or it leaks with its periodic explicit-LAC flush task.
                currentLedger.asyncClose((closeRc, closedLedger, closeCtx) -> {
                    if (closeRc != Code.OK) {
                        log.debug("[{}] Error when closing ledger after it was concurrently modified. "
                                + "ledgerId={}, status={}", name, currentLedger.getId(),
                                BKException.getMessage(closeRc));
                    }
                }, null);
            } else {
                log.error("[{}] Fencing the topic to ensure durability and consistency(the current ledger was"
                    + " concurrent modified by a other bookie client, which is not expected)."
                    + " Current ledger: {}, lastAddConfirmed: {} (the value stored may be larger), error coder: {}.",
                    name, currentLedger.getId(), currentLedger.getLastAddConfirmed(), rc);
                // Stop switching ledger and write topic metadata, to avoid messages lost. The doc of
                // LedgerHandle also mentioned this: https://github.com/apache/bookkeeper/blob/release-4.17.2/
                // bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2047-L2048.
                handleBadVersion(new BadVersionException("the current ledger " + currentLedger.getId()
                    + " was concurrent modified by a other bookie client. The error code is: " + errorCode));
            }
        }, null, true);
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
            // The close of the managed ledger fails the pending adds, after the add that filled its ledger completed
            return;
        } else if (state.isFenced()) {
            clearPendingAddEntries(new ManagedLedgerFencedException("Managed ledger is fenced"));
            return;
        } else if (state == State.Terminated) {
            // The managed ledger was terminated during the write operation: the ledger got closed under the in-flight
            // adds, and no new ledger will be created to retry them
            clearPendingAddEntries(new ManagedLedgerTerminatedException("Managed ledger was terminated"));
            return;
        } else {
            // In case we get multiple write errors for different outstanding write request, we should close the ledger
            // just once
            return;
        }

        long entriesInLedger = lastAddConfirmed != null ? lastAddConfirmed + 1 : lh.getLastAddConfirmed() + 1;
        if (log.isDebugEnabled()) {
            log.debug("[{}] Ledger has been closed id={} entries={}", name, lh.getId(), entriesInLedger);
        }
        if (entriesInLedger > 0) {
            ledgers.compute(lh.getId(), (ledgerId, oldInfo) -> {
                LedgerInfo info = new LedgerInfo();
                if (oldInfo != null) {
                    info.copyFrom(oldInfo);
                } else {
                    info.setLedgerId(ledgerId);
                }
                return info.setEntries(entriesInLedger).setSize(lh.getLength()).setTimestamp(clock.millis());
            });
        } else {
            // The last ledger was empty, so we can discard it
            ledgers.remove(lh.getId());
            mbean.startDataLedgerDeleteOp();
        }

        trimConsumedLedgersInBackground();

        maybeOffloadInBackground(AUTOMATIC_OFFLOAD_TRIGGER);

        createLedgerAfterClosed();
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
            log.info("[{}] Creating a new ledger after closed {}", name,
                    currentLedger == null ? "null" : currentLedger.getId());
            STATE_UPDATER.set(this, State.CreatingLedger);
            this.lastLedgerCreationInitiationTimestamp = System.currentTimeMillis();
            mbean.startDataLedgerCreateOp();
            CreateCallback createCallback = newLedgerCreationCallback();
            // Use the executor here is to avoid use the Zookeeper thread to create the ledger which will lead
            // to deadlock at the zookeeper client, details to see https://github.com/apache/pulsar/issues/13736
            this.executor.execute(() ->
                    asyncCreateLedger(bookKeeper, config, digestType, createCallback, Collections.emptyMap()));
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
    @Override
    public void rollCurrentLedgerIfFull() {
        log.info("[{}] Start checking if current ledger is full", name);
        if (currentLedgerEntries > 0 && currentLedgerIsFull()
                && STATE_UPDATER.compareAndSet(this, State.LedgerOpened, State.ClosingLedger)) {
            currentLedger.asyncClose(new AsyncCallback.CloseCallback() {
                @Override
                public void closeComplete(int rc, LedgerHandle lh, Object o) {
                    checkArgument(currentLedger.getId() == lh.getId(), "ledgerId %s doesn't match with "
                                  + "acked ledgerId %s", currentLedger.getId(), lh.getId());

                    if (rc == BKException.Code.OK) {
                        if (log.isDebugEnabled()) {
                            log.debug("[{}] Successfully closed ledger {}, trigger by rollover full ledger",
                                    name, lh.getId());
                        }
                    } else {
                        log.warn("[{}] Error when closing ledger {}, trigger by rollover full ledger, Status={}",
                                name, lh.getId(), BKException.getMessage(rc));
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
                    log.info("[{}] Unable to find position for predicate {}. Use the first position {} instead.", name,
                            predicate, startPosition);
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
                log.warn("[{}] Unable to find position for predicate {}. failedReadPosition={}", name, predicate,
                        failedReadPosition.orElse(null), exception);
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
                log.warn("[{}] The callback of a failed add threw an exception", name, t);
            }
        }
    }

    void asyncReadEntries(OpReadEntry opReadEntry) {
        opReadEntry.notifyReadStarted();
        final State state = STATE_UPDATER.get(this);
        if (state.isFenced() || state == State.Closed) {
            opReadEntry.readEntriesFailed(new ManagedLedgerFencedException(), opReadEntry.ctx);
            return;
        }

        long ledgerId = opReadEntry.readPosition.getLedgerId();

        LedgerHandle currentLedger = this.currentLedger;

        if (currentLedger != null && ledgerId == currentLedger.getId()) {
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
                log.info("[{}] All entries in ledger {} have been acked, skipping ledger opening", name, ledgerId);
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
                log.error("[{}] Error opening ledger for reading at position {} - {}", name, opReadEntry.readPosition,
                        ex.getMessage());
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

    CompletableFuture<ReadHandle> getLedgerHandle(long ledgerId) {
        if (readHandlesReleased) {
            return FutureUtil.failedFuture(
                    new ManagedLedgerAlreadyClosedException("Managed ledger was already closed"));
        }
        CompletableFuture<ReadHandle> ledgerHandle = ledgerCache.get(ledgerId);
        if (ledgerHandle != null) {
            return ledgerHandle;
        }

        // If not present try again and create if necessary
        return ledgerCache.computeIfAbsent(ledgerId, lid -> {
            // Open the ledger for reading if it was not already opened
            if (log.isDebugEnabled()) {
                log.debug("[{}] Asynchronously opening ledger {} for read", name, ledgerId);
            }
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
                openFuture = bookKeeper.newOpenLedgerOp().withRecovery(!isReadOnly()).withLedgerId(ledgerId)
                        .withDigestType(config.getDigestType()).withPassword(config.getPassword()).execute();

            } else if (info != null && info.hasOffloadContext() && info.getOffloadContext().isComplete()) {

                UUID uid = new UUID(info.getOffloadContext().getUidMsb(), info.getOffloadContext().getUidLsb());
                // TODO: improve this to load ledger offloader by driver name recorded in metadata
                Map<String, String> offloadDriverMetadata = OffloadUtils.getOffloadDriverMetadata(info);
                offloadDriverMetadata.put("ManagedLedgerName", name);
                log.info("[{}] Opening ledger {} from offload driver {} with uid {}", name, ledgerId,
                        config.getLedgerOffloader().getOffloadDriverName(), uid);
                openFuture = config.getLedgerOffloader().readOffloaded(ledgerId, uid,
                        offloadDriverMetadata);
            } else {
                openFuture = bookKeeper.newOpenLedgerOp().withRecovery(!isReadOnly()).withLedgerId(ledgerId)
                        .withDigestType(config.getDigestType()).withPassword(config.getPassword()).execute();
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
                        log.warn("[{}] Failed to close a Ledger ReadHandle {} opened while closing", name, ledgerId,
                                closeEx);
                        return null;
                    });
                    promise.completeExceptionally(
                            new ManagedLedgerAlreadyClosedException("Managed ledger was already closed"));
                } else {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Successfully opened ledger {} for reading", name, ledgerId);
                    }
                    promise.complete(res);
                }
            }, executor);
            return promise;
        });
    }

    // Temporary read handles have no cache owner to close them when the managed ledger is unloaded.
    static CompletableFuture<Void> closeReadHandleAsync(ReadHandle handle, Logger log) {
        return FutureUtil.supplySafely(handle::closeAsync).exceptionally(error -> {
            if (log.isDebugEnabled()) {
                log.debug("Failed to close temporary read handle for ledger {}", handle.getId(), error);
            }
            return null;
        });
    }

    void invalidateReadHandle(long ledgerId) {
        CompletableFuture<ReadHandle> rhf = ledgerCache.remove(ledgerId);
        if (rhf != null) {
            rhf.thenCompose(r -> {
                if (r instanceof OffloadedLedgerHandle) {
                    log.info("[{}] Closing ledger {} from offload driver {}", name, ledgerId,
                            config.getLedgerOffloader().getOffloadDriverName());
                }
                return r.closeAsync().exceptionally(ex -> {
                    log.warn("[{}] Failed to close ledger {} ReadHandle with type {}", name, ledgerId,
                            r.getClass().getName(), ex);
                    return null;
                });
            }).exceptionally(ex -> {
                log.warn("[{}] Failed to close Ledger ReadHandle {}:", name, ledgerId, ex);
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
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Removed ledger read handle {} from cache", name, ledgerId);
                }
            }
            ledgerHandle.closeAsync()
                    .exceptionally(ex -> {
                        log.warn("[{}] Failed to close a Ledger ReadHandle:", name, ex);
                        return null;
                    });
        } else {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Ledger that encountered read error is current ledger", name);
            }
        }
    }

    @Override
    public void asyncReadEntry(Position position, ReadEntryCallback callback, Object ctx) {
        LedgerHandle currentLedger = this.currentLedger;
        if (log.isDebugEnabled()) {
            log.debug("[{}] Reading entry ledger {}: {}", name, position.getLedgerId(), position.getEntryId());
        }
        if (position.getLedgerId() == currentLedger.getId()) {
            asyncReadEntry(currentLedger, position, callback, ctx);
        } else if (ledgers.containsKey(position.getLedgerId())) {
            getLedgerHandle(position.getLedgerId()).thenAccept(ledger -> asyncReadEntry(ledger, position, callback,
                    ctx)).exceptionally(ex -> {
                log.error("[{}] Error opening ledger for reading at position {} - {}", name, position, ex.getMessage());
                callback.readEntryFailed(ManagedLedgerException.getManagedLedgerException(ex.getCause()), ctx);
                return null;
            });
        } else {
            log.error("[{}] Failed to get message with ledger {}:{} the ledgerId does not belong to this topic "
                    + "or has been deleted.", name, position.getLedgerId(), position.getEntryId());
            callback.readEntryFailed(new LedgerNotExistException("Message not found, "
                    + "the ledgerId does not belong to this topic or has been deleted"), ctx);
        }

    }

    private void internalReadFromLedger(ReadHandle ledger, OpReadEntry opReadEntry) {

        if (opReadEntry.readPosition.compareTo(opReadEntry.maxPosition) > 0) {
            opReadEntry.checkReadCompletion();
            return;
        }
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
            opReadEntry.checkReadCompletion();
            return;
        }

        // can read max position entryId
        if (ledger.getId() == opReadEntry.maxPosition.getLedgerId()) {
            lastEntryInLedger = min(opReadEntry.maxPosition.getEntryId(), lastEntryInLedger);
        }

        if (firstEntry > lastEntryInLedger) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] No more messages to read from ledger={} lastEntry={} readEntry={}", name,
                        ledger.getId(), lastEntryInLedger, firstEntry);
            }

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

            opReadEntry.checkReadCompletion();
            return;
        }

        long lastEntry = min(firstEntry + opReadEntry.getNumberOfEntriesToRead() - 1, lastEntryInLedger);

        // Filer out and skip unnecessary read entry
        if (opReadEntry.skipCondition != null) {
            long firstValidEntry = -1L;
            long lastValidEntry = -1L;
            long entryId = firstEntry;
            for (; entryId <= lastEntry; entryId++) {
                if (opReadEntry.skipCondition.test(PositionFactory.create(ledger.getId(), entryId))) {
                    if (firstValidEntry != -1L) {
                        break;
                    }
                } else {
                    if (firstValidEntry == -1L) {
                        firstValidEntry = entryId;
                    }

                    lastValidEntry = entryId;
                }
            }

            // If all positions in [firstEntry...lastEntry] are filtered out, advance the read position
            // without issuing a ledger read.
            if (firstValidEntry == -1L) {
                final Position lastScannedPosition = PositionFactory.create(ledger.getId(), lastEntry);
                // The whole scan window was skipped. If the last scanned position is individually deleted,
                // hop over its deleted range instead of advancing one window at a time.
                final Position nextReadPosition = opReadEntry.cursor.getNextAvailablePosition(lastScannedPosition);
                opReadEntry.updateReadPosition(nextReadPosition);
                opReadEntry.checkReadCompletion();
                return;
            }

            firstEntry = firstValidEntry;
            lastEntry = lastValidEntry;
        }

        if (log.isDebugEnabled()) {
            log.debug("[{}] Reading entries from ledger {} - first={} last={}", name, ledger.getId(), firstEntry,
                    lastEntry);
        }
        asyncReadEntry(ledger, firstEntry, lastEntry, opReadEntry, opReadEntry.ctx);
    }

    protected void asyncReadEntry(ReadHandle ledger, Position position, ReadEntryCallback callback, Object ctx) {
        mbean.addEntriesRead(1);
        if (config.getReadEntryTimeoutSeconds() > 0) {
            // set readOpCount to uniquely validate if ReadEntryCallbackWrapper is already recycled
            long readOpCount = READ_OP_COUNT_UPDATER.incrementAndGet(this);
            long createdTime = System.nanoTime();
            ReadEntryCallbackWrapper readCallback = ReadEntryCallbackWrapper.create(name, position.getLedgerId(),
                    position.getEntryId(), callback, readOpCount, createdTime, ctx);
            lastReadCallback = readCallback;
            entryCache.asyncReadEntry(ledger, position, readCallback, readOpCount);
        } else {
            entryCache.asyncReadEntry(ledger, position, callback, ctx);
        }
    }

    protected void asyncReadEntry(ReadHandle ledger, long firstEntry, long lastEntry, OpReadEntry opReadEntry,
            Object ctx) {
        IntSupplier expectedReadCount = opReadEntry.cursor::getNumberOfCursorsAtSamePositionOrBefore;
        if (config.getReadEntryTimeoutSeconds() > 0) {
            // set readOpCount to uniquely validate if ReadEntryCallbackWrapper is already recycled
            long readOpCount = READ_OP_COUNT_UPDATER.incrementAndGet(this);
            long createdTime = System.nanoTime();
            ReadEntryCallbackWrapper readCallback = ReadEntryCallbackWrapper.create(name, ledger.getId(), firstEntry,
                    opReadEntry, readOpCount, createdTime, ctx);
            lastReadCallback = readCallback;
            entryCache.asyncReadEntry(ledger, firstEntry, lastEntry, expectedReadCount, readCallback, readOpCount);
        } else {
            entryCache.asyncReadEntry(ledger, firstEntry, lastEntry, expectedReadCount, opReadEntry, ctx);
        }
    }

    static final class ReadEntryCallbackWrapper implements ReadEntryCallback, ReadEntriesCallback {

        volatile ReadEntryCallback readEntryCallback;
        volatile ReadEntriesCallback readEntriesCallback;
        String name;
        long ledgerId;
        long entryId;
        volatile long readOpCount = -1;
        private static final AtomicLongFieldUpdater<ReadEntryCallbackWrapper> READ_OP_COUNT_UPDATER =
                AtomicLongFieldUpdater.newUpdater(ReadEntryCallbackWrapper.class, "readOpCount");
        volatile long createdTime = -1;
        volatile Object cntx;

        final Handle<ReadEntryCallbackWrapper> recyclerHandle;

        private ReadEntryCallbackWrapper(Handle<ReadEntryCallbackWrapper> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        static ReadEntryCallbackWrapper create(String name, long ledgerId, long entryId, ReadEntryCallback callback,
                long readOpCount, long createdTime, Object ctx) {
            ReadEntryCallbackWrapper readCallback = RECYCLER.get();
            readCallback.name = name;
            readCallback.ledgerId = ledgerId;
            readCallback.entryId = entryId;
            readCallback.readEntryCallback = callback;
            readCallback.cntx = ctx;
            readCallback.readOpCount = readOpCount;
            readCallback.createdTime = createdTime;
            return readCallback;
        }

        static ReadEntryCallbackWrapper create(String name, long ledgerId, long entryId, ReadEntriesCallback callback,
                long readOpCount, long createdTime, Object ctx) {
            ReadEntryCallbackWrapper readCallback = RECYCLER.get();
            readCallback.name = name;
            readCallback.ledgerId = ledgerId;
            readCallback.entryId = entryId;
            readCallback.readEntriesCallback = callback;
            readCallback.cntx = ctx;
            readCallback.readOpCount = readOpCount;
            readCallback.createdTime = createdTime;
            return readCallback;
        }

        @Override
        public void readEntryComplete(Entry entry, Object ctx) {
            long reOpCount = reOpCount(ctx);
            ReadEntryCallback callback = this.readEntryCallback;
            Object cbCtx = this.cntx;
            if (recycle(reOpCount)) {
                callback.readEntryComplete(entry, cbCtx);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] read entry already completed for {}-{}", name, ledgerId, entryId);
                }
                entry.release();
            }
        }

        @Override
        public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
            long reOpCount = reOpCount(ctx);
            ReadEntryCallback callback = this.readEntryCallback;
            Object cbCtx = this.cntx;
            if (recycle(reOpCount)) {
                callback.readEntryFailed(exception, cbCtx);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] read entry already completed for {}-{}", name, ledgerId, entryId);
                }
            }
        }

        @Override
        public void readEntriesComplete(List<Entry> returnedEntries, Object ctx) {
            long reOpCount = reOpCount(ctx);
            ReadEntriesCallback callback = this.readEntriesCallback;
            Object cbCtx = this.cntx;
            if (recycle(reOpCount)) {
                callback.readEntriesComplete(returnedEntries, cbCtx);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] read entry already completed for {}-{}", name, ledgerId, entryId);
                }
                returnedEntries.forEach(Entry::release);
            }
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            long reOpCount = reOpCount(ctx);
            ReadEntriesCallback callback = this.readEntriesCallback;
            Object cbCtx = this.cntx;
            if (recycle(reOpCount)) {
                callback.readEntriesFailed(exception, cbCtx);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] read entry already completed for {}-{}", name, ledgerId, entryId);
                }
            }
        }

        private long reOpCount(Object ctx) {
            return (ctx instanceof Long) ? (long) ctx : -1;
        }

        public void readFailed(ManagedLedgerException exception, Object ctx) {
            if (readEntryCallback != null) {
                readEntryFailed(exception, ctx);
            } else if (readEntriesCallback != null) {
                readEntriesFailed(exception, ctx);
            }
            // It happens when timeout-thread and read-callback both recycles at the same time.
            // this read-callback has already been recycled so, do nothing..
        }

        private boolean recycle(long readOpCount) {
            if (readOpCount != -1
                    && READ_OP_COUNT_UPDATER.compareAndSet(ReadEntryCallbackWrapper.this, readOpCount, -1)) {
                createdTime = -1;
                readEntryCallback = null;
                readEntriesCallback = null;
                ledgerId = -1;
                entryId = -1;
                name = null;
                recyclerHandle.recycle(this);
                return true;
            }
            return false;
        }

        private static final Recycler<ReadEntryCallbackWrapper> RECYCLER = new Recycler<ReadEntryCallbackWrapper>() {
            @Override
            protected ReadEntryCallbackWrapper newObject(Handle<ReadEntryCallbackWrapper> handle) {
                return new ReadEntryCallbackWrapper(handle);
            }
        };

    }

    @Override
    public ManagedLedgerMXBean getStats() {
        return mbean;
    }

    public boolean hasMoreEntries(Position position) {
        Position lastPos = lastConfirmedEntry;
        boolean result = position.compareTo(lastPos) <= 0;
        if (log.isDebugEnabled()) {
            log.debug("[{}] hasMoreEntries: pos={} lastPos={} res={}", name, position, lastPos, result);
        }
        return result;
    }

    // slowest reader position is earliest mark delete position when cacheEvictionByMarkDeletedPosition=true
    // it is the earliest read position when cacheEvictionByMarkDeletedPosition=false
    private void invalidateEntriesUpToSlowestReaderPosition() {
        if (entryCache.getSize() <= 0 || config.isCacheEvictionByExpectedReadCount()) {
            return;
        }
        Position slowestReaderPosition = activeCursors.getSlowestCursorPosition();
        Position evictionPos = slowestReaderPosition != null ? slowestReaderPosition : PositionFactory.LATEST;
        Position currentEvictionPosition = cacheEvictionPosition.getAndUpdate(currentValue -> {
            if (currentValue == null || currentValue == PositionFactory.LATEST
                    || currentValue.compareTo(evictionPos) < 0) {
                return evictionPos;
            } else {
                return currentValue;
            }
        });
        // when currentEvictionPosition is null, it means there is no eviction task in progress
        if (currentEvictionPosition == null) {
            // start a new eviction task that will invalidate entries up to slowest reader position when the task
            // gets executed. The cacheEvictionPosition could get updates by other threads before the task gets
            // executed. This minimizes the number of eviction tasks that get executed.
            executor.execute(() -> {
                Position latestEvictionPosition = cacheEvictionPosition.getAndSet(null);
                if (latestEvictionPosition == PositionFactory.LATEST) {
                    entryCache.clear();
                } else if (latestEvictionPosition != null) {
                    entryCache.invalidateEntries(latestEvictionPosition);
                }
            });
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
        if (config.isCacheEvictionByExpectedReadCount()) {
            activeCursors.updateCursor(cursor, newPosition);
        } else {
            Pair<Position, Position> slowestPositions = activeCursors.cursorUpdated(cursor, newPosition);
            if (slowestPositions != null && !slowestPositions.getLeft().equals(slowestPositions.getRight())) {
                invalidateEntriesUpToSlowestReaderPosition();
            }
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

    void notifyCursors() {
        while (true) {
            final ManagedCursorImpl waitingCursor = waitingCursors.poll();
            if (waitingCursor == null) {
                break;
            }
            waitingCursor.notifyWaitingCursorDequeued();
            executor.execute(waitingCursor::notifyEntriesAvailable);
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
                    log.debug("No need to reset cursor: {}, current ledger is the last ledger.", cursor);
                }
            } else {
                // It's possible that the ledger at the mark-deleted position is empty and has been deleted already.
                log.debug("Cursor: {} mark-deleted position ledger does not exist in the managed-ledger.", cursor);
            }

            int compareResult = lastAckedPosition.compareTo(markDeletedPosition);
            if (compareResult > 0) {
                Position finalPosition = lastAckedPosition;
                log.info("Mark deleting cursor:{} from {} to {} since ledger consumed completely.", cursor,
                        markDeletedPosition, lastAckedPosition);
                long startPersistMdPosition = System.currentTimeMillis();
                cursor.asyncMarkDelete(lastAckedPosition, null, new MarkDeleteCallback() {
                    @Override
                    public void markDeleteComplete(Object ctx) {
                        log.info("Successfully persisted cursor position for cursor:{} to {}, cost {} ms", cursor,
                                finalPosition, System.currentTimeMillis() - startPersistMdPosition);
                        future.complete(null);
                    }

                    @Override
                    public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                        log.warn("Failed to mark delete: {} from {} to {}. ", cursor, cursor.getMarkDeletedPosition(),
                                finalPosition, exception);
                        future.completeExceptionally(exception);
                    }
                }, null);
            } else if (compareResult == 0) {
                log.debug("No need to reset cursor: {}, last acked position equals to current mark-delete position {}.",
                        cursor, markDeletedPosition);
                future.complete(null);
            } else {
                // Should not happen
                log.warn("Ledger rollover tries to mark delete an already mark-deleted position. Current mark-delete:"
                        + " {} -- attempted position: {}", markDeletedPosition, lastAckedPosition);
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Offload task was rejected", name, t);
            }
        } else {
            log.warn("[{}] Unexpected failure while offloading ledgers", name, t);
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
        if (exception != null && log.isDebugEnabled()) {
            log.debug("Failed to automatically offload ledgers", exception);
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
            if (info.getTimestamp() == 0L) {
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
            log.info("[{}] Going to automatically offload ledgers {}"
                            + ", total size = {}, already offloaded = {}, to offload = {}",
                    name, toOffload.stream().map(LedgerInfo::getLedgerId).collect(Collectors.toList()),
                    sizeSummed, alreadyOffloadedSize, toOffloadSize);
            offloadLoop(unlockingPromise, toOffload, PositionFactory.LATEST, Optional.empty());
        } else {
            // offloadLoop will complete immediately with an empty list to offload
            log.debug("[{}] Nothing to offload, total size = {}, already offloaded = {}, "
                            + "threshold = [managedLedgerOffloadThresholdInBytes:{}, "
                            + "managedLedgerOffloadThresholdInSeconds:{}]",
                    name, sizeSummed, alreadyOffloadedSize, offloadThresholdInBytes,
                    TimeUnit.MILLISECONDS.toSeconds(offloadTimeThresholdMillis));
            unlockingPromise.complete(PositionFactory.LATEST);
        }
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
                                log.info("[{}] Offloaded ledger {} can be released ({} ms elapsed since last access)",
                                        name, ledgerId, delta);
                                ledgersToRelease.add(ledgerId);
                            } else if (log.isDebugEnabled()) {
                                log.debug(
                                        "[{}] Offloaded ledger {} cannot be released ({} ms elapsed since last access)",
                                        name, ledgerId, delta);
                            }
                        } else if (pendingRead < 0) {
                            log.error("[{}] Offloaded ledger {} went to a wrong state because its pending read is a"
                                + " negative value {}. Please raise an issue to https://github.com/apache/pulsar", name,
                                ledgerId, pendingRead);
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

        try {
            boolean nothingToTrim = !tryTrimLedgers(isTruncate, promise);
            if (nothingToTrim) {
                promise.complete(null);
            }
        } catch (Exception e) {
            promise.completeExceptionally(e);
        }
    }

    /**
     * Attempts to trim after the caller has acquired the trimmer mutex.
     *
     * @return true if a retry or metadata callback will complete the promise, false if there is nothing to trim
     */
    private boolean tryTrimLedgers(boolean isTruncate, CompletableFuture<?> promise) throws ManagedLedgerException {
        List<LedgerInfo> ledgersToDelete = new ArrayList<>();
        List<LedgerInfo> offloadedLedgersToDelete = new ArrayList<>();
        Optional<OffloadPolicies> optionalOffloadPolicies = getOffloadPoliciesIfAppendable();
        Throwable submitFailure = null;
        synchronized (this) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Start TrimConsumedLedgers. ledgers={} totalSize={}", name, ledgers.keySet(),
                        TOTAL_SIZE_UPDATER.get(this));
            }
            State currentState = STATE_UPDATER.get(this);
            if (currentState == State.Closed) {
                log.debug("[{}] Ignoring trimming request since the managed ledger was already closed", name);
                trimmerMutex.unlock();
                throw new ManagedLedgerAlreadyClosedException("Can't trim closed ledger");
            }
            // Allow for FencedForDeletion
            if (currentState == State.Fenced) {
                log.debug("[{}] Ignoring trimming request since the managed ledger was already fenced", name);
                trimmerMutex.unlock();
                throw new ManagedLedgerFencedException("Can't trim fenced ledger");
            }
            // The slowest position below only covers the cursors in the container: a cursor that is still being
            // recovered (or created) isn't there yet, and its mark-delete position may be in any ledger
            if (!uninitializedCursors.isEmpty()) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Deferring trimming until the cursors {} are initialized", name,
                            uninitializedCursors.keySet());
                }
                trimmerMutex.unlock();
                scheduleDeferredTrimming(isTruncate, promise);
                return true;
            }
            if (!failedLazyRecoveryCursors.isEmpty()) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Ignoring trimming request since cursors {} failed to recover", name,
                            failedLazyRecoveryCursors);
                }
                trimmerMutex.unlock();
                throw new ManagedLedgerException(
                        "Can't trim ledger until cursors are recovered: " + failedLazyRecoveryCursors);
            }

            long slowestReaderLedgerId = -1;
            final LazyLoadableValue<Long> slowestNonDurationLedgerId =
                    new LazyLoadableValue(() -> getTheSlowestNonDurationReadPosition().getLedgerId());
            final long retentionSizeInMB = config.getRetentionSizeInMB();
            final long retentionTimeMs = config.getRetentionTimeMillis();
            final long totalSizeOfML = TOTAL_SIZE_UPDATER.get(this);
            if (!cursors.hasDurableCursors()) {
                // At this point the lastLedger will be pointing to the
                // ledger that has just been closed, therefore the +1 to
                // include lastLedger in the trimming.
                slowestReaderLedgerId = currentLedger.getId() + 1;
            } else {
                Position slowestReaderPosition = cursors.getSlowestCursorPosition();
                if (slowestReaderPosition != null) {
                    // The slowest reader position is the mark delete position.
                    // If the slowest reader position point the last entry in the ledger x,
                    // the slowestReaderLedgerId should be x + 1 and the ledger x could be deleted.
                    LedgerInfo ledgerInfo = ledgers.get(slowestReaderPosition.getLedgerId());
                    if (ledgerInfo != null && ledgerInfo.getLedgerId() != currentLedger.getId()
                            && ledgerInfo.getEntries() == slowestReaderPosition.getEntryId() + 1) {
                        slowestReaderLedgerId = slowestReaderPosition.getLedgerId() + 1;
                    } else {
                        slowestReaderLedgerId = slowestReaderPosition.getLedgerId();
                    }
                } else {
                    trimmerMutex.unlock();
                    throw new ManagedLedgerException("Couldn't find reader position");
                }
            }

            if (log.isDebugEnabled()) {
                log.debug("[{}] Slowest consumer ledger id: {}", name, slowestReaderLedgerId);
            }

            long totalSizeToDelete = 0;
            // skip ledger if retention constraint met
            Iterator<LedgerInfo> ledgerInfoIterator =
                    ledgers.headMap(slowestReaderLedgerId, false).values().iterator();
            while (ledgerInfoIterator.hasNext()){
                LedgerInfo ls = ledgerInfoIterator.next();
                // currentLedger can not be deleted
                if (ls.getLedgerId() == currentLedger.getId()) {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Ledger {} skipped for deletion as it is currently being written to", name,
                                ls.getLedgerId());
                    }
                    break;
                }
                // if truncate, all ledgers besides currentLedger are going to be deleted
                if (isTruncate) {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Ledger {} will be truncated with ts {}",
                                name, ls.getLedgerId(), ls.getTimestamp());
                    }
                    ledgersToDelete.add(ls);
                    continue;
                }

                totalSizeToDelete += ls.getSize();
                boolean overRetentionQuota = isLedgerRetentionOverSizeQuota(retentionSizeInMB, totalSizeOfML,
                        totalSizeToDelete);
                boolean expired = hasLedgerRetentionExpired(retentionTimeMs, ls.getTimestamp());
                if (log.isDebugEnabled()) {
                    log.debug(
                            "[{}] Checking ledger {} -- time-old: {} sec -- "
                                    + "expired: {} -- over-quota: {} -- current-ledger: {}",
                            name, ls.getLedgerId(), (clock.millis() - ls.getTimestamp()) / 1000.0, expired,
                            overRetentionQuota, currentLedger.getId());
                }

                if (expired || overRetentionQuota) {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Ledger {} has expired or over quota, expired is: {}, ts: {}, "
                                        + "overRetentionQuota is: {}, ledge size: {}",
                                name, ls.getLedgerId(), expired, ls.getTimestamp(), overRetentionQuota, ls.getSize());
                    }
                    ledgersToDelete.add(ls);
                } else {
                    // once retention constraint has been met, skip check
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Ledger {} not deleted. Neither expired nor over-quota", name, ls.getLedgerId());
                    }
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

            for (LedgerInfo ls : ledgers.values()) {
                if (isOffloadedNeedsDelete(ls.getOffloadContext(), optionalOffloadPolicies)
                        && !ledgersToDelete.contains(ls)) {
                    log.debug("[{}] Ledger {} has been offloaded, bookkeeper ledger needs to be deleted", name,
                            ls.getLedgerId());
                    offloadedLedgersToDelete.add(ls);
                }
            }

            if (ledgersToDelete.isEmpty() && offloadedLedgersToDelete.isEmpty()) {
                trimmerMutex.unlock();
                return false;
            }

            if (currentState == State.CreatingLedger // Give up now and schedule a new trimming
                    || !metadataMutex.tryLock()) { // Avoid deadlocks with other operations updating the ledgers list
                trimmerMutex.unlock();
                scheduleDeferredTrimming(isTruncate, promise);
                return true;
            }

            try {
                // Refresh candidates in case a property update or shadow source callback modified ledgers before
                // metadataMutex was acquired.
                ledgersToDelete.replaceAll(ls -> ledgers.get(ls.getLedgerId()));
                offloadedLedgersToDelete.replaceAll(ls -> ledgers.get(ls.getLedgerId()));
                ledgersToDelete.removeIf(Objects::isNull);
                offloadedLedgersToDelete.removeIf(Objects::isNull);
                advanceCursorsIfNecessary(ledgersToDelete);
            } catch (Exception e) {
                log.info("[{}] Failed to advance cursors while trimming ledgers: {}", name, e.getMessage());
                metadataMutex.unlock();
                trimmerMutex.unlock();
                throw e;
            }

            // After an asynchronous failure, only deletion excludes concurrent cursor creation.
            final boolean restoreOnAsyncFailure = currentState == State.FencedForDeletion;
            final AtomicBoolean callbackCompleted = new AtomicBoolean();
            final MetaStoreCallback<Void> callback = new MetaStoreCallback<Void>() {
                @Override
                public void operationComplete(Void result, Stat stat) {
                    if (!callbackCompleted.compareAndSet(false, true)) {
                        return;
                    }
                    try {
                        log.info("[{}] End TrimConsumedLedgers. ledgers={} totalSize={}", name, ledgers.size(),
                                TOTAL_SIZE_UPDATER.get(ManagedLedgerImpl.this));
                        ledgersStat = stat;
                    } finally {
                        metadataMutex.unlock();
                        trimmerMutex.unlock();
                    }

                    try {
                        for (LedgerInfo ls : ledgersToDelete) {
                            log.info("[{}] Removing ledger {} - size: {}", name, ls.getLedgerId(), ls.getSize());
                            asyncDeleteLedger(ls.getLedgerId(), ls);
                        }
                        for (LedgerInfo ls : offloadedLedgersToDelete) {
                            log.info("[{}] Deleting offloaded ledger {} from bookkeeper - size: {}", name,
                                    ls.getLedgerId(), ls.getSize());
                            invalidateReadHandle(ls.getLedgerId());
                            asyncDeleteLedgerFromBookKeeper(ls.getLedgerId()).thenAccept(__ -> {
                                log.info("[{}] Deleted and invalidated offloaded ledger {} from bookkeeper - size: {}",
                                        name, ls.getLedgerId(), ls.getSize());
                            }).exceptionally(ex -> {
                                log.error("[{}] Failed to delete offloaded ledger {} from bookkeeper - size: {}",
                                        name, ls.getLedgerId(), ls.getSize(), ex);
                                return null;
                            });
                        }
                        promise.complete(null);
                    } catch (Throwable t) {
                        // Do not let the metadata store report this as a failure of the update: the update succeeded,
                        // and a second completion of the callback would release the mutexes twice
                        promise.completeExceptionally(t);
                    }
                }

                @Override
                public void operationFailed(MetaStoreException e) {
                    if (!callbackCompleted.compareAndSet(false, true)) {
                        return;
                    }
                    log.warn("[{}] Failed to update the list of ledgers after trimming", name, e);
                    try {
                        handleBadVersion(e);
                    } catch (Throwable t) {
                        log.error("[{}] Failed to fence the managed ledger", name, t);
                    } finally {
                        if (restoreOnAsyncFailure) {
                            synchronized (ManagedLedgerImpl.this) {
                                restoreLedgersAfterFailedTrim(ledgersToDelete, offloadedLedgersToDelete);
                            }
                        }
                        metadataMutex.unlock();
                        trimmerMutex.unlock();
                    }

                    promise.completeExceptionally(e);
                }
            };

            try {
                doDeleteLedgers(ledgersToDelete);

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

                if (log.isDebugEnabled()) {
                    log.debug("[{}] Updating of ledgers list after trimming", name);
                }
                store.asyncUpdateLedgerIds(name, getManagedLedgerInfo(), ledgersStat, callback);
            } catch (Throwable t) {
                if (callbackCompleted.compareAndSet(false, true)) {
                    // Submission failed while we still hold the monitor. No new cursor has seen the trimmed list.
                    restoreLedgersAfterFailedTrim(ledgersToDelete, offloadedLedgersToDelete);
                    metadataMutex.unlock();
                    trimmerMutex.unlock();
                    submitFailure = t;
                }
            }
        }
        if (submitFailure != null) {
            promise.completeExceptionally(submitFailure);
        }
        return true;
    }

    /**
     * Restore entries before releasing the metadata and trimmer mutexes. The caller must hold the managed
     * ledger monitor and ensure no new cursor has observed the shortened ledger list.
     */
    private void restoreLedgersAfterFailedTrim(List<LedgerInfo> ledgersToDelete,
                                               List<LedgerInfo> offloadedLedgersToDelete) {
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Ledger {} no longer needs to be read, close the cached readHandle", name, ledgerId);
            }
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
                log.info("[{}] Ledger {} contains the current last confirmed entry {}, and it is going to be "
                        + "deleted", name, ls.getLedgerId(), currentLastConfirmedEntry);
            }

            invalidateReadHandle(ls.getLedgerId());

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
                log.warn("[{}] Cache invalidation of ledger {} rejected by the executor, invalidating inline", name,
                        ls.getLedgerId(), e);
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
            log.warn("[{}] The ledgers to be trim are all empty, skip to advance non-durable cursors: {}",
                    name, ledgersToDelete);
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
                        log.warn("[{}] Failed to mark delete while trimming data ledgers: {}", name,
                                exception.getMessage());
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
            log.error("[{}] Error deleting managed ledger", name, exception.get());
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
                log.error("[{}] Error truncating ledger for deletion", name, exc);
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

                    log.warn("[{}] Failed to delete cursor {}: {}", name, cursor, exception.getMessage(), exception);
                    cursorDeleteException.compareAndSet(null, exception);
                    if (cursorsToDelete.decrementAndGet() == 0) {
                        // Trigger callback only once
                        callback.deleteLedgerFailed(exception, ctx);
                    }
                }
            }, null);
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Skipping deletion of ledger {} not owned by this managed ledger", name, ledgerId);
            }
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Skipping deletion of ledger {} not owned by this managed ledger", name, ledgerId);
            }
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
                log.warn("[{}] Ledger was already deleted {}", name, ledgerId);
                future.complete(null);
            } else if (rc != BKException.Code.OK) {
                log.error("[{}] Error deleting ledger {} : {}", name, ledgerId, BKException.getMessage(rc));
                if (retry <= 1) {
                    // The latest once of retry has failed
                    log.warn("[{}] Failed to delete ledger after retries {}, code: {}", name, ledgerId, rc);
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
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Deleted ledger {}", name, ledgerId);
                }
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Skipping deletion of ledger {} not owned by this managed ledger", name, ledgerId);
            }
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
                        log.warn("[{}] The ledger deletion executor was shut down before deleting the ledger {}",
                                name, ledgerId);
                        cb.deleteComplete(BKException.Code.ClientClosedException, ctx);
                        return;
                    }
                    try {
                        deleteLedgerSemaphore.acquire();
                        bookKeeper.asyncDeleteLedger(ledgerId, cbWrapper, ctx);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        log.error("[{}] Interrupted while waiting to delete ledger {}", name, ledgerId);
                        // No permit was acquired, so report to the caller directly instead of through cbWrapper.
                        cb.deleteComplete(BKException.Code.ClientClosedException, ctx);
                    }
                });
            } catch (RejectedExecutionException e) {
                // The executor has been shut down. The permit was not acquired, so report the failure to the
                // caller directly instead of leaving it waiting for a callback that would never be invoked.
                log.warn("[{}] The ledger deletion executor rejected the deletion of the ledger {}", name,
                        ledgerId, e);
                cb.deleteComplete(BKException.Code.ClientClosedException, ctx);
            }
        } else {
            bookKeeper.asyncDeleteLedger(ledgerId, cb, ctx);
        }
    }

    @VisibleForTesting
    @SuppressWarnings("checkstyle:fallthrough")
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Deleting ledger {}", name, ls);
            }
            asyncDeleteLedgerWithConcurrencyLimit(ls.getLedgerId(), (rc, ctx1) -> {
                switch (rc) {
                case Code.NoSuchLedgerExistsException:
                case Code.NoSuchLedgerExistsOnMetadataServerException:
                    log.warn("[{}] Ledger {} not found when deleting it", name, ls.getLedgerId());
                    // Continue anyway

                case BKException.Code.OK:
                    if (ledgersToDelete.decrementAndGet() == 0) {
                        // All ledgers deleted, now remove ML metadata
                        deleteMetadata(callback, ctx);
                    }
                    break;

                default:
                    // Handle error
                    log.warn("[{}] Failed to delete ledger {} -- {}", name, ls.getLedgerId(),
                            BKException.getMessage(rc) + " code " + rc);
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
                    log.info("[{}] Successfully deleted managed ledger", name);
                    factory.close(ManagedLedgerImpl.this);
                    callback.deleteLedgerComplete(ctx);
                }

                @Override
                public void operationFailed(MetaStoreException e) {
                    if (!completed.compareAndSet(false, true)) {
                        return;
                    }
                    metadataMutex.unlock();
                    log.warn("[{}] Failed to delete managed ledger", name, e);
                    factory.close(ManagedLedgerImpl.this);
                    callback.deleteLedgerFailed(e, ctx);
                }
            });
        } catch (Throwable t) {
            if (completed.compareAndSet(false, true)) {
                metadataMutex.unlock();
                log.warn("[{}] Failed to delete managed ledger", name, t);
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
            log.error("[{}] Error offloading. pos = {}", name, pos, e.getCause());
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
                && !(requestOffloadTo.getLedgerId() == currentLedger.getId()
                        && requestOffloadTo.getEntryId() == 0)) {
            log.warn("[{}] Cannot start offload at position {} - LastConfirmedEntry: {}", name, pos,
                    lastConfirmedEntry);
            callback.offloadFailed(new InvalidCursorPositionException("Invalid position for offload: " + pos), ctx);
            return;
        }

        Position firstUnoffloaded;

        Queue<LedgerInfo> ledgersToOffload = new ConcurrentLinkedQueue<>();
        synchronized (this) {
            log.info("[{}] Start ledgersOffload. ledgers={} totalSize={}", name, ledgers.keySet(),
                    TOTAL_SIZE_UPDATER.get(this));

            if (STATE_UPDATER.get(this) == State.Closed) {
                log.info("[{}] Ignoring offload request since the managed ledger was already closed", name);
                callback.offloadFailed(
                        new ManagedLedgerAlreadyClosedException("Can't offload closed managed ledger (" + name + ")"),
                        ctx);
                return;
            }

            if (ledgers.isEmpty()) {
                log.info("[{}] Tried to offload a managed ledger with no ledgers, giving up", name);
                callback.offloadFailed(new ManagedLedgerAlreadyClosedException(
                        "Can't offload managed ledger (" + name + ") with no ledgers"), ctx);
                return;
            }

            long current = ledgers.lastKey();

            // the first ledger which will not be offloaded. Defaults to current,
            // in the case that the whole headmap is offloaded. Otherwise, it will
            // be set as we iterate through the headmap values
            long firstLedgerRetained = current;
            for (LedgerInfo ls : ledgers.headMap(current).values()) {
                if (requestOffloadTo.getLedgerId() > ls.getLedgerId()) {
                    // don't offload if ledger has already been offloaded, or is empty
                    if (!ls.getOffloadContext().isComplete() && ls.getSize() > 0) {
                        ledgersToOffload.add(ls);
                    }
                } else {
                    firstLedgerRetained = ls.getLedgerId();
                    break;
                }
            }
            firstUnoffloaded = PositionFactory.create(firstLedgerRetained, 0);
        }

        if (ledgersToOffload.isEmpty()) {
            log.info("[{}] No ledgers to offload", name);
            callback.offloadComplete(firstUnoffloaded, ctx);
            return;
        }

        if (offloadMutex.tryLock()) {
            log.info("[{}] Going to offload ledgers {}", name,
                    ledgersToOffload.stream().map(LedgerInfo::getLedgerId).collect(Collectors.toList()));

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
            log.info("[{}] Skipping ledger {} that is already offloaded", name, info.getLedgerId());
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
                                            log.error("[{}] Failed to update offloaded metadata for the ledgerId {}"
                                                            + " uuid {}, the offloaded data will not be cleaned up",
                                                    name, ledgerId, uuid, exception);
                                            return;
                                        } else {
                                            log.error("[{}] Failed to offload data for the ledgerId {} uuid {}, "
                                                            + "clean up the offloaded data",
                                                    name, ledgerId, uuid, exception);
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
                            log.warn("[{}] Exception occurred for ledgerId {} uuid {} timestamp {} during offload",
                                    name, ledgerId, uuid, lastOffloadFailureTimestamp, exception);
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
                            log.info("[{}] offload for ledgerId {} timestamp {} succeed", name, ledgerId,
                                    lastOffloadSuccessTimestamp);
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
        log.info("[{}] Preparing metadata to offload ledger {} with uuid {}", name, ledgerId, uuid);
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
                        log.warn("[{}] Failed to prepare ledger {} for offload, uuid {}",
                                 name, ledgerId, uuid, exception);
                    } else {
                        log.info("[{}] Metadata prepared for offload of ledger {} with uuid {}", name, ledgerId, uuid);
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
        log.info("[{}] Found previous offload attempt for ledger {}, old uuid {}, uuid {}, cleaning up",
                name, ledgerId, oldUuid, uuid);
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
        log.info("[{}] Completing metadata for offload of ledger {} with uuid {}", name, ledgerId, uuid);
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
                        log.info("[{}] End Offload. ledger={}, uuid={}", name, ledgerId, uuid);
                    } else {
                        log.warn("[{}] Failed to complete offload of ledger {}, uuid {}",
                                 name, ledgerId, uuid, exception);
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
            log.warn("[{}] Getting number of entries with an invalid range {} and {}", name, fromPosition, toPosition);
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
                Long lid = ledgers.ceilingKey(currentLedgerId + 1);
                currentLedgerId = lid != null ? lid : ledgers.lastKey();
                currentEntryId = 0;
            }
        }

        Position positionToReturn = getPreviousPosition(PositionFactory.create(currentLedgerId, currentEntryId));
        if (positionToReturn.compareTo(lastConfirmedEntry) > 0) {
            positionToReturn = lastConfirmedEntry;
        }
        if (log.isDebugEnabled()) {
            log.debug("getPositionAfterN: Start position {}:{}, startIncluded: {}, Return position {}:{}",
                    startPosition.getLedgerId(), startPosition.getEntryId(), startRange, positionToReturn.getLedgerId(),
                    positionToReturn.getEntryId());
        }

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
        if (log.isDebugEnabled()) {
            log.debug("IsValid position: {} -- last: {}", position, lac);
        }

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
            // A recovered terminated ledger can have no retained data ledgers. Its final position
            // is still the boundary for a new cursor, including when the ledger was always empty.
            return lastPosition;
        }
        long ledgerId = firstLedger.getKey();
        if (ledgerId > lastPosition.getLedgerId()) {
            checkState(firstLedger.getValue().getEntries() == 0);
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
     * Get the last position written in the managed ledger, alongside with the associated counter.
     */
    Pair<Position, Long> getLastPositionAndCounter() {
        Position pos;
        long count;

        do {
            pos = lastConfirmedEntry;
            count = ENTRIES_ADDED_COUNTER_UPDATER.get(this);

            // Ensure no entry was written while reading the two values
        } while (pos.compareTo(lastConfirmedEntry) != 0);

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
            pos = getFirstPosition();
            lastPositionAndCounter = getLastPositionAndCounter();
            count = lastPositionAndCounter.getRight()
                    - getNumberOfEntries(Range.openClosed(pos, lastPositionAndCounter.getLeft()));
        } while (pos.compareTo(getFirstPosition()) != 0
                || lastPositionAndCounter.getLeft().compareTo(getLastPosition()) != 0);
        return Pair.of(pos, count);
    }

    public void activateCursor(ManagedCursor cursor) {
        synchronized (activeCursors) {
            if (!isCursorActive(cursor)) {
                activeCursors.add(cursor, getCursorPositionForCacheEviction(cursor));
            }
        }
    }

    public void deactivateCursor(ManagedCursor cursor) {
        deactivateCursorByName(cursor.getName());
    }

    private void deactivateCursorByName(String cursorName) {
        synchronized (activeCursors) {
            if (activeCursors.removeCursor(cursorName)) {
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
        return activeCursors.get(cursor.getName()) != null;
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

                boolean switchLedger = timeSinceLedgerCreationMs > config.getMinimumRolloverTimeMs();
                if (log.isDebugEnabled()) {
                    log.debug("Diff: {}, threshold: {} -- switch: {}", clock.millis() - lastLedgerCreatedTimestamp,
                            config.getMinimumRolloverTimeMs(), switchLedger);
                }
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
        ManagedLedgerInfo mlInfo = new ManagedLedgerInfo();
        mlInfo.addAllLedgerInfos(ledgers.values());
        return buildManagedLedgerInfo(mlInfo);
    }

    private ManagedLedgerInfo buildManagedLedgerInfo(ManagedLedgerInfo mlInfo) {
        if (state == State.Terminated) {
            mlInfo.setTerminatedPosition()
                    .setLedgerId(lastConfirmedEntry.getLedgerId())
                    .setEntryId(lastConfirmedEntry.getEntryId());
        }
        if (managedLedgerInterceptor != null) {
            managedLedgerInterceptor.onUpdateManagedLedgerInfo(propertiesMap);
        }
        for (Map.Entry<String, String> property : propertiesMap.entrySet()) {
            mlInfo.addProperty().setKey(property.getKey()).setValue(property.getValue());
        }

        return mlInfo;
    }

    /**
     * Throws an exception if the managed ledger has been previously fenced.
     *
     * @throws ManagedLedgerException
     */
    private void checkFenced() throws ManagedLedgerException {
        if (STATE_UPDATER.get(this).isFenced()) {
            log.error("[{}] Attempted to use a fenced managed ledger", name);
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
        if (state == State.Closed) {
            // Preserve the terminal state so late cursor recovery releases its local handle.
            return;
        }
        log.info("{} Moving to Fenced state", name);
        State prev = STATE_UPDATER.getAndSet(this, State.Fenced);
        if (prev != State.Fenced) {
            clearPendingAddEntries(new ManagedLedgerFencedException("ManagedLedger "
                + name + " is fenced"));
        }
    }

    synchronized void setFencedForDeletion() {
        log.info("{} Moving to FencedForDeletion state", name);
        State prev = STATE_UPDATER.getAndSet(this, State.FencedForDeletion);
        if (prev != State.FencedForDeletion) {
            clearPendingAddEntries(new ManagedLedgerFencedException("ManagedLedger "
                + name + " is fenced"));
        }
    }

    MetaStore getStore() {
        return store;
    }

    @Override
    public ManagedLedgerConfig getConfig() {
        return config;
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

    public static ManagedLedgerException createManagedLedgerException(int bkErrorCode) {
        if (bkErrorCode == BKException.Code.TooManyRequestsException) {
            return new TooManyRequestsException("Too many request error from bookies");
        } else if (isBkErrorNotRecoverable(bkErrorCode)) {
            if (isNoSuchLedgerExistsException(bkErrorCode)) {
                return new LedgerNotExistException(BKException.getMessage(bkErrorCode));
            } else {
                return new NonRecoverableLedgerException(BKException.getMessage(bkErrorCode));
            }
        } else {
            return new ManagedLedgerException(BKException.getMessage(bkErrorCode) + " error code: " + bkErrorCode);
        }
    }

    public static ManagedLedgerException createManagedLedgerException(Throwable t) {
        if (t == null) {
            return new ManagedLedgerException("Unknown exception");
        }
        Throwable cause = FutureUtil.unwrapCompletionException(t);
        if (cause == null) {
            log.error("Exception with null cause for ManagedLedgerException.", t);
            return new ManagedLedgerException("Unknown exception", t);
        }
        if (cause instanceof org.apache.bookkeeper.client.api.BKException) {
            return createManagedLedgerException(((org.apache.bookkeeper.client.api.BKException) cause).getCode());
        } else if (cause instanceof ManagedLedgerException) {
            return (ManagedLedgerException) cause;
        } else {
            log.error("Unknown exception for ManagedLedgerException.", cause);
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
     */
    protected void asyncCreateLedger(BookKeeper bookKeeper, ManagedLedgerConfig config, DigestType digestType,
            CreateCallback cb, Map<String, byte[]> metadata) {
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
                log.error("[{}] Serialize the placement configuration failed", name, e);
                cb.createComplete(Code.UnexpectedConditionException, null, ledgerFutureHook);
                return;
            }
        }
        createdLedgerCustomMetadata = finalMetadata;
        try {
            bookKeeper.asyncCreateLedger(config.getEnsembleSize(), config.getWriteQuorumSize(),
                    config.getAckQuorumSize(), digestType, config.getPassword(), cb, ledgerFutureHook, finalMetadata);
        } catch (Throwable cause) {
            log.error("[{}] Encountered unexpected error when creating ledger",
                name, cause);
            ledgerFutureHook.completeExceptionally(cause);
            cb.createComplete(Code.UnexpectedConditionException, null, ledgerFutureHook);
            return;
        }

        ScheduledFuture timeoutChecker = scheduledExecutor.schedule(() -> {
            if (!ledgerFutureHook.isDone()
                    && ledgerFutureHook.completeExceptionally(new TimeoutException(name + " Create ledger timeout"))) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Timeout creating ledger", name);
                }
                cb.createComplete(BKException.Code.TimeoutException, null, ledgerFutureHook);
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Ledger already created when timeout task is triggered", name);
                }
            }
        }, config.getMetadataOperationsTimeoutSeconds(), TimeUnit.SECONDS);

        ledgerFutureHook.whenComplete((ignore, ex) -> {
            timeoutChecker.cancel(false);
        });
    }

    public Clock getClock() {
        return clock;
    }

    /**
     * check if ledger-op task is already completed by timeout-task. If completed then delete the created ledger
     * @return
     */
    protected boolean checkAndCompleteLedgerOpTask(int rc, LedgerHandle lh, Object ctx) {
        if (ctx instanceof CompletableFuture) {
            // ledger-creation is already timed out and callback is already completed so, delete this ledger and return.
            if (((CompletableFuture) ctx).complete(lh) || rc == BKException.Code.TimeoutException) {
                return false;
            } else {
                if (rc == BKException.Code.OK) {
                    log.warn("[{}]-{} ledger creation timed-out, deleting ledger", this.name, lh.getId());
                    // The ledger was just created for this managed ledger or one of its cursors, and nothing references
                    // it. Delete it even if this managed ledger doesn't own the ledgers it lists.
                    asyncDeleteLedgerWithRetry(new CompletableFuture<>(), lh.getId(), DEFAULT_LEDGER_DELETE_RETRIES);
                }
                return true;
            }
        }
        return false;
    }

    private void scheduleTimeoutTask() {
        // disable timeout task checker if timeout <= 0
        if (config.getAddEntryTimeoutSeconds() > 0 || config.getReadEntryTimeoutSeconds() > 0) {
            long timeoutSec = Math.min(config.getAddEntryTimeoutSeconds(), config.getReadEntryTimeoutSeconds());
            timeoutSec = timeoutSec <= 0
                    ? Math.max(config.getAddEntryTimeoutSeconds(), config.getReadEntryTimeoutSeconds())
                    : timeoutSec;
            this.timeoutTask = this.scheduledExecutor.scheduleAtFixedRate(
                    catchingAndLoggingThrowables(this::checkTimeouts), timeoutSec, timeoutSec, TimeUnit.SECONDS);
        }
    }

    private void checkTimeouts() {
        final State state = STATE_UPDATER.get(this);
        if (state == State.Closed
                || state.isFenced()) {
            return;
        }
        if (config.getAddEntryTimeoutSeconds() > 0) {
            scheduleAddTimeoutCheck();
        }
        checkReadTimeout();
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
                log.warn("[{}] Failed to add entry {}:{} in time-out {} sec", this.name,
                        opAddEntry.ledger != null ? opAddEntry.ledger.getId() : -1,
                        opAddEntry.entryId, timeoutSec);
                currentLedgerTimeoutTriggered.set(true);
                opAddEntry.handleAddFailure(opAddEntry.ledger, null);
            }
        }
    }

    private void checkReadTimeout() {
        long timeoutSec = config.getReadEntryTimeoutSeconds();
        if (timeoutSec < 1) {
            return;
        }
        ReadEntryCallbackWrapper callback = this.lastReadCallback;
        long readOpCount = callback != null ? callback.readOpCount : 0;
        boolean timeout = callback != null && (TimeUnit.NANOSECONDS
                .toSeconds(System.nanoTime() - callback.createdTime) >= timeoutSec);
        if (readOpCount > 0 && timeout) {
            log.warn("[{}]-{}-{} read entry timeout after {} sec", this.name, this.lastReadCallback.ledgerId,
                    this.lastReadCallback.entryId, timeoutSec);
            callback.readFailed(createManagedLedgerException(BKException.Code.TimeoutException), readOpCount);
            LAST_READ_CALLBACK_UPDATER.compareAndSet(this, callback, null);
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
        return propertiesMap;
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
        updateProperties(properties, false, null);
    }

    @Override
    public void asyncSetProperties(Map<String, String> properties, final UpdatePropertiesCallback callback,
        Object ctx) {
        asyncUpdateProperties(properties, false, null, callback, ctx);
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
            log.error("[{}] Update managedLedger's properties failed", name, result.exception);
            throw result.exception;
        }
    }

    private void asyncUpdateProperties(Map<String, String> properties, boolean isDelete,
        String deleteKey, final UpdatePropertiesCallback callback, Object ctx) {
        if (isDelete && ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY.equals(deleteKey)) {
            // The property marks that the ledgers listed by this managed ledger belong to another managed ledger.
            callback.updatePropertiesFailed(new ManagedLedgerException(
                    "Property " + deleteKey + " cannot be removed"), ctx);
            return;
        }
        if (!metadataMutex.tryLock()) {
            // Defer update for later
            scheduledExecutor.schedule(() -> asyncUpdateProperties(properties, isDelete, deleteKey,
                callback, ctx), 100, TimeUnit.MILLISECONDS);
            return;
        }
        if (isDelete) {
            propertiesMap.remove(deleteKey);
        } else {
            propertiesMap.putAll(properties);
        }
        store.asyncUpdateLedgerIds(name, getManagedLedgerInfo(), ledgersStat, new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat version) {
                ledgersStat = version;
                callback.updatePropertiesComplete(propertiesMap, ctx);
                metadataMutex.unlock();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                log.error("[{}] Update managedLedger's properties failed", name, e);
                handleBadVersion(e);
                callback.updatePropertiesFailed(e, ctx);
                metadataMutex.unlock();
            }
        });
    }

    @VisibleForTesting
    public void setEntriesAddedCounter(long count) {
        ENTRIES_ADDED_COUNTER_UPDATER.set(this, count);
    }

    private static final Logger log = LoggerFactory.getLogger(ManagedLedgerImpl.class);

    @Override
    public CompletableFuture<Void> asyncTruncate() {
        return asyncTruncate(false);
    }

    // When asyncTruncate is called by asyncDelete, the argument should be true because cursors will not be accessed
    // after the managed ledger is deleted.
    private CompletableFuture<Void> asyncTruncate(boolean ignoreCursorFailure) {

        final List<CompletableFuture<Void>> futures = new ArrayList();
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
                        log.warn("Failed to clear backlog for cursor {}", cursor.getName(), exception);
                        future.complete(null);
                    } else {
                        future.completeExceptionally(exception);
                    }
                }
            }, null);
            futures.add(future);
        }
        CompletableFuture<Void> future = new CompletableFuture();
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
        Map<Long, CompletableFuture<LedgerMetadata>> ledgerMetadataFutures = new HashMap();
        if (includeLedgerMetadata) {
            ledgersInfos.forEach(li -> {
                long ledgerId = li.getLedgerId();
                ledgerMetadataFutures.put(ledgerId, this.getLedgerMetadata(ledgerId).exceptionally(throwable -> {
                    log.warn("Getting metadata for ledger {} failed.", ledgerId, throwable);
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
            log.info("[{}] Closing inactive ledger, last-add entry {}", name, lastAddEntryTimeMs);
            if (STATE_UPDATER.compareAndSet(this, State.LedgerOpened, State.ClosingLedger)) {
                LedgerHandle currentLedger = this.currentLedger;
                currentLedger.asyncClose((rc, lh, o) -> {
                    checkArgument(currentLedger.getId() == lh.getId(), "ledgerId %s doesn't match with "
                            + "acked ledgerId %s", currentLedger.getId(), lh.getId());

                    if (rc == BKException.Code.OK) {
                        if (log.isDebugEnabled()) {
                            log.debug("[{}] Successfully closed ledger {}, trigger by inactive ledger check",
                                    name, lh.getId());
                        }
                    } else {
                        log.warn("[{}] Error when closing ledger {}, trigger by inactive ledger check, Status={}",
                                name, lh.getId(), BKException.getMessage(rc));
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
        if (minBacklogCursorsForCaching < 1 || config.isCacheEvictionByExpectedReadCount()) {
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
            if (log.isDebugEnabled()) {
                log.info("{} Enabling cache read = {} for {}", name,
                        cursorsInSameBacklogRange >= minBacklogCursorsForCaching, cursor.getKey().getName());
            }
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
