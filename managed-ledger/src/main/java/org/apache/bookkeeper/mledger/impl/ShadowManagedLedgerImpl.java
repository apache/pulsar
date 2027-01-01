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

import static org.apache.bookkeeper.mledger.util.Errors.isNoSuchLedgerExistsException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.NestedPositionInfo;
import org.apache.pulsar.metadata.api.Stat;

/**
 * Detailed design can be found in <a href="https://github.com/apache/pulsar/issues/16153">PIP-180</a>.
 */
@CustomLog
public class ShadowManagedLedgerImpl extends ManagedLedgerImpl {
    private final String sourceMLName;
    private volatile Stat sourceLedgersStat;
    // Shadow adds carry source positions even when the last ledger has no BookKeeper handle.
    private volatile long currentSourceLedgerId = -1;
    // Until the load is finished, updates of the source are not applied. Only the newest one is kept.
    private boolean loaded;
    private ManagedLedgerInfo pendingSourceInfo;
    private Stat pendingSourceStat;
    // Kept so that closing this instance unwatches the source only if no other instance has started watching it
    private final MetaStore.UpdateCallback<ManagedLedgerInfo> sourceManagedLedgerInfoCallback =
            (managedLedgerInfo, stat) ->
                    executor.execute(() -> processSourceManagedLedgerInfo(managedLedgerInfo, stat));

    public ShadowManagedLedgerImpl(ManagedLedgerFactoryImpl factory, BookKeeper bookKeeper,
                                   MetaStore store, ManagedLedgerConfig config,
                                   OrderedScheduler scheduledExecutor,
                                   String name, final Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
        super(factory, bookKeeper, store, config, scheduledExecutor, name, mlOwnershipChecker);
        this.sourceMLName = config.getShadowSourceName();
        // ShadowManagedLedgerImpl does not implement add entry timeout yet, so this variable will always be false.
        this.currentLedgerTimeoutTriggered = new AtomicBoolean(false);
    }

    /**
     * ShadowManagedLedger init steps:
     * 1. this.initialize : read source managedLedgerInfo
     * 2. super.initialize : read its own read source managedLedgerInfo
     * 3. this.initializeBookKeeper
     * 4. super.initializeCursors
     */
    @Override
    synchronized void initialize(ManagedLedgerInitializeLedgerCallback callback, Object ctx) {
        log.info().attr("name", name).attr("source", sourceMLName).log("Opening shadow managed ledger");
        executor.execute(() -> doInitialize(callback, ctx));
    }

    private void doInitialize(ManagedLedgerInitializeLedgerCallback callback, Object ctx) {
        if (failInitializationIfAbandoned(callback)) {
            return;
        }
        store.watchManagedLedgerInfo(sourceMLName, sourceManagedLedgerInfoCallback);
        readSourceLedgers(new ManagedLedgerInitializeLedgerCallback() {
            @Override
            public void initializeComplete() {
                callback.initializeComplete();
                executor.execute(ShadowManagedLedgerImpl.this::finishLoad);
            }

            @Override
            public void initializeFailed(ManagedLedgerException e) {
                callback.initializeFailed(e);
            }
        }, ctx);
    }

    private void readSourceLedgers(ManagedLedgerInitializeLedgerCallback callback, Object ctx) {
        // Fetch the list of existing ledgers in the source managed ledger
        store.getManagedLedgerInfo(sourceMLName, false, null, new MetaStore.MetaStoreCallback<>() {
            @Override
            public void operationComplete(ManagedLedgerInfo readInfo, Stat readStat) {
                log.debug().attr("name", name)
                        .attr("source", sourceMLName)
                        .attr("mlInfo", readInfo)
                        .log("Source ML info");
                ManagedLedgerInfo mlInfo = loadSourceLedgers(readInfo, readStat);
                if (mlInfo == null) {
                    // The list was read again because its last ledger doesn't exist, but the source still lists it.
                    // Continue without that ledger.
                    ShadowManagedLedgerImpl.super.initialize(callback, ctx);
                    return;
                }
                if (mlInfo.getLedgerInfosCount() == 0) {
                    // Small chance here, since shadow topic is created after source topic exists.
                    log.warn().attr("name", name)
                            .attr("source", sourceMLName)
                            .attr("mlInfo", mlInfo)
                            .attr("stat", sourceLedgersStat)
                            .log("Source topic ledger list is empty");
                    ShadowManagedLedgerImpl.super.initialize(callback, ctx);
                    return;
                }

                if (mlInfo.hasTerminatedPosition()) {
                    NestedPositionInfo terminatedPosition = mlInfo.getTerminatedPosition();
                    lastConfirmedEntry =
                            PositionFactory.create(terminatedPosition.getLedgerId(), terminatedPosition.getEntryId());
                    log.info().attr("name", name)
                            .attr("source", sourceMLName)
                            .attr("lastConfirmedEntry", lastConfirmedEntry)
                            .log("Recovering managed ledger terminated");
                }

                LedgerInfo lastLedger = ledgers.lastEntry().getValue();
                final long lastLedgerId = lastLedger.getLedgerId();
                if (isOffloadedAndDeletedFromBookKeeper(lastLedger)) {
                    useOffloadedLedger(lastLedger, mlInfo.hasTerminatedPosition());
                    STATE_UPDATER.set(ShadowManagedLedgerImpl.this, State.LedgerOpened);
                    ShadowManagedLedgerImpl.super.initialize(callback, ctx);
                    return;
                }
                mbean.startDataLedgerOpenOp();
                AsyncCallback.OpenCallback opencb = (rc, lh, ctx1) -> executor.execute(() -> {
                    mbean.endDataLedgerOpenOp();
                    log.debug().attr("name", name).attr("ledgerId", lastLedgerId).log("Opened source ledger");
                    if (rc == BKException.Code.OK) {
                        LedgerInfo info =
                                new LedgerInfo()
                                        .setLedgerId(lastLedgerId)
                                        .setEntries(lh.getLastAddConfirmed() + 1)
                                        .setSize(lh.getLength())
                                        .setTimestamp(clock.millis());
                        ledgers.put(lastLedgerId, info);

                        //Always consider the last ledger is opened in source.
                        STATE_UPDATER.set(ShadowManagedLedgerImpl.this, State.LedgerOpened);
                        currentLedger = lh;
                        currentSourceLedgerId = lastLedgerId;

                        if (managedLedgerInterceptor != null) {
                            managedLedgerInterceptor
                                    .onManagedLedgerLastLedgerInitialize(name, createLastEntryHandle(lh))
                                    .thenRun(() -> ShadowManagedLedgerImpl.super.initialize(callback, ctx))
                                    .exceptionally(ex -> {
                                        callback.initializeFailed(
                                                new ManagedLedgerException.ManagedLedgerInterceptException(
                                                        ex.getCause()));
                                        return null;
                                    });
                        } else {
                            ShadowManagedLedgerImpl.super.initialize(callback, ctx);
                        }
                    } else if (isNoSuchLedgerExistsException(rc)) {
                        log.warn().attr("name", name).attr("ledgerId", lastLedgerId).log("Source ledger not found");
                        ledgers.remove(lastLedgerId);
                        // The source can have deleted the ledger after its list was read. Load the new list then.
                        readSourceLedgers(callback, ctx);
                    } else {
                        log.error().attr("name", name)
                                .attr("ledgerId", lastLedgerId)
                                .attr("errorMessage", BKException.getMessage(rc))
                                .log("Failed to open source ledger");
                        callback.initializeFailed(createManagedLedgerException(rc));
                    }
                });
                //open ledger in readonly mode.
                bookKeeper.newOpenLedgerOp()
                        .withRecovery(false)
                        .withLedgerId(lastLedgerId)
                        .withDigestType(config.getDigestType())
                        .withPassword(config.getPassword())
                        .withOrderingKey(name)
                        .execute()
                        .whenComplete((rh, ex) -> completeOpenCallback(log, lastLedgerId, opencb, rh, ex));

            }

            @Override
            public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                if (e instanceof ManagedLedgerException.MetadataNotFoundException) {
                    callback.initializeFailed(new ManagedLedgerException.ManagedLedgerNotFoundException(e));
                } else {
                    callback.initializeFailed(new ManagedLedgerException(e));
                }
            }
        });
    }

    /**
     * Loads the ledgers of the source from a read of its ledger list, or from an update that arrived before that read
     * completed if the update is newer. Later updates are applied after the load.
     *
     * @return the ledger list that was loaded, or null if neither is newer than the list that is already loaded
     */
    private synchronized ManagedLedgerInfo loadSourceLedgers(ManagedLedgerInfo readInfo, Stat readStat) {
        boolean updateIsNewer = pendingSourceStat != null && pendingSourceStat.getVersion() > readStat.getVersion();
        ManagedLedgerInfo mlInfo = updateIsNewer ? pendingSourceInfo : readInfo;
        Stat stat = updateIsNewer ? pendingSourceStat : readStat;
        pendingSourceInfo = null;
        pendingSourceStat = null;
        if (sourceLedgersStat != null && sourceLedgersStat.getVersion() >= stat.getVersion()) {
            return null;
        }
        sourceLedgersStat = stat;
        ledgers.clear();
        for (int i = 0; i < mlInfo.getLedgerInfosCount(); i++) {
            LedgerInfo ls = mlInfo.getLedgerInfoAt(i);
            ledgers.put(ls.getLedgerId(), ls);
        }
        return mlInfo;
    }

    /**
     * Applies the newest update of the source that arrived during the load. Later updates are applied directly.
     */
    private synchronized void finishLoad() {
        if (state == State.Closed || state.isFenced()) {
            return;
        }
        loaded = true;
        if (pendingSourceInfo != null) {
            processSourceManagedLedgerInfo(pendingSourceInfo, pendingSourceStat);
            pendingSourceInfo = null;
            pendingSourceStat = null;
        }
    }

    @Override
    protected synchronized void initializeBookKeeper(ManagedLedgerInitializeLedgerCallback callback) {
        if (failInitializationIfAbandoned(callback)) {
            return;
        }
        log.debug().attr("name", name).attr("ledgers", ledgers).log("Initializing bookkeeper for shadowManagedLedger");

        // Calculate total entries and size
        Iterator<LedgerInfo> iterator = ledgers.values().iterator();
        while (iterator.hasNext()) {
            LedgerInfo li = iterator.next();
            if (li.getEntries() > 0) {
                NUMBER_OF_ENTRIES_UPDATER.addAndGet(this, li.getEntries());
                TOTAL_SIZE_UPDATER.addAndGet(this, li.getSize());
            } else if (li.getLedgerId() != currentSourceLedgerId) {
                iterator.remove();
            } else {
                // Recovery sets a close time, but the empty current ledger is still open in the source.
                li.setTimestamp(0);
            }
        }

        initLastConfirmedEntry();
        // Keep the shadow source in the stored properties, so that the ledgers listed by this managed ledger
        // are known to belong to the source managed ledger also when it is opened or deleted without this config.
        if (config.getShadowSource() != null) {
            propertiesMap.put(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, config.getShadowSource());
        }
        // Save it back to ensure all nodes exist and properties are persisted.
        store.asyncUpdateLedgerIds(name, getManagedLedgerInfo(), ledgersStat, new MetaStore.MetaStoreCallback<>() {
            @Override
            public void operationComplete(Void result, Stat stat) {
                ledgersStat = stat;
                initializeCursors(callback);
            }

            @Override
            public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                handleBadVersion(e);
                callback.initializeFailed(new ManagedLedgerException(e));
            }
        });
    }

    private void useOffloadedLedger(LedgerInfo ledger, boolean terminated) {
        // The source has closed this ledger. Keep its final counts and offload context for reads.
        currentSourceLedgerId = ledger.getLedgerId();
        if (!terminated) {
            lastConfirmedEntry = PositionFactory.create(currentSourceLedgerId, ledger.getEntries() - 1);
        }
    }

    private boolean offloadedWhileOpening(long ledgerId, LedgerHandle handle) {
        // A newer source update may have installed the offload context while BookKeeper was opening the ledger.
        LedgerInfo info = ledgers.get(ledgerId);
        if (info == null || !isOffloadedAndDeletedFromBookKeeper(info)) {
            return false;
        }
        if (handle != null) {
            closeReadHandleAsync(handle, log);
        }
        return true;
    }

    private void initLastConfirmedEntry() {
        if (currentLedger == null) {
            return;
        }
        lastConfirmedEntry = PositionFactory.create(currentLedger.getId(), currentLedger.getLastAddConfirmed());
        // bypass empty ledgers, find last ledger with Message if possible.
        while (lastConfirmedEntry.getEntryId() == -1) {
            Map.Entry<Long, LedgerInfo> formerLedger = ledgers.lowerEntry(lastConfirmedEntry.getLedgerId());
            if (formerLedger != null) {
                LedgerInfo ledgerInfo = formerLedger.getValue();
                lastConfirmedEntry = PositionFactory.create(ledgerInfo.getLedgerId(), ledgerInfo.getEntries() - 1);
            } else {
                break;
            }
        }
    }

    @Override
    protected synchronized void internalAsyncAddEntry(OpAddEntry addOperation) {
        if (!beforeAddEntry(addOperation)) {
            return;
        }
        if (state != State.LedgerOpened) {
            addOperation.failed(new ManagedLedgerException("Managed ledger is not opened"));
            return;
        }

        if (addOperation.getCtx() == null || !(addOperation.getCtx() instanceof Position position)) {
            addOperation.failed(new ManagedLedgerException("Illegal addOperation context object."));
            return;
        }

        log.debug().attr("name", name)
                .attr("ledgerId", currentSourceLedgerId)
                .attr("entries", currentLedgerEntries)
                .attr("posLedgerId", position.getLedgerId())
                .attr("posEntryId", position.getEntryId())
                .log("Add entry into shadow ledger");
        pendingAddEntries.add(addOperation);
        if (position.getLedgerId() <= currentSourceLedgerId) {
            // Write into lastLedger
            if (position.getLedgerId() == currentSourceLedgerId) {
                addOperation.setLedger(currentLedger);
            }
            currentLedgerEntries = position.getEntryId();
            currentLedgerSize += addOperation.data.readableBytes();
            addOperation.initiateShadowWrite();
        } // for addOperation with ledgerId > currentLedger, will be processed in `updateLedgersIdsComplete`
        lastAddEntryTimeMs = System.currentTimeMillis();
    }

    /**
     * terminate is not allowed on shadow topic.
     * @param callback
     * @param ctx
     */
    @Override
    public synchronized void asyncTerminate(AsyncCallbacks.TerminateCallback callback, Object ctx) {
        callback.terminateFailed(new ManagedLedgerException("Terminate is not allowed on shadow topic."), ctx);
    }

    /**
     * Handle source ManagedLedgerInfo updates.
     * Update types:
     * 1. new ledgers.
     * 2. old ledgers deleted.
     * 3. old ledger offload info updated (including ledger deleted from bookie by offloader)
     */
    private synchronized void processSourceManagedLedgerInfo(ManagedLedgerInfo mlInfo, Stat stat) {

        log.debug().attr("name", name)
                .attr("source", sourceMLName)
                .attr("mlInfo", mlInfo)
                .attr("previousStat", sourceLedgersStat)
                .attr("stat", stat)
                .log("New SourceManagedLedgerInfo");
        // A notification queued before close must not reopen the shadow. A pending deletion still needs updates.
        if (state == State.Closed) {
            return;
        }
        if (!loaded) {
            // The load is still using the ledgers and the current ledger. It picks up the newest update itself.
            if (pendingSourceStat == null || pendingSourceStat.getVersion() < stat.getVersion()) {
                pendingSourceInfo = mlInfo;
                pendingSourceStat = stat;
            }
            return;
        }
        if (sourceLedgersStat.getVersion() >= stat.getVersion()) {
            log.warn().attr("previousStat", sourceLedgersStat)
                    .attr("currentStat", stat)
                    .log("Newer version of mlInfo is already processed");
            return;
        }
        sourceLedgersStat = stat;

        if (mlInfo.hasTerminatedPosition()) {
            NestedPositionInfo terminatedPosition = mlInfo.getTerminatedPosition();
            lastConfirmedEntry =
                    PositionFactory.create(terminatedPosition.getLedgerId(), terminatedPosition.getEntryId());
            log.info().attr("name", name)
                    .attr("source", sourceMLName)
                    .attr("lastConfirmedEntry", lastConfirmedEntry)
                    .log("Process managed ledger terminated");
        }

        TreeMap<Long, LedgerInfo> newLedgerInfos = new TreeMap<>();
        for (int i = 0; i < mlInfo.getLedgerInfosCount(); i++) {
            LedgerInfo ls = mlInfo.getLedgerInfoAt(i);
            newLedgerInfos.put(ls.getLedgerId(), ls);
        }

        for (Map.Entry<Long, LedgerInfo> ledgerInfoEntry : newLedgerInfos.entrySet()) {
            Long ledgerId = ledgerInfoEntry.getKey();
            LedgerInfo ledgerInfo = ledgerInfoEntry.getValue();
            if (ledgerInfo.getEntries() > 0) {
                LedgerInfo oldLedgerInfo = ledgers.put(ledgerId, ledgerInfo);
                if (oldLedgerInfo == null) {
                    log.info().attr("name", name).attr("ledgerId", ledgerId).log("Read new ledger info from source");
                } else {
                    if (!oldLedgerInfo.equals(ledgerInfo)) {
                        log.info().attr("name", name)
                                .attr("ledgerId", ledgerId)
                                .log("Old ledger info updated in source");
                        // ledger deleted from bookkeeper by offloader.
                        if (ledgerInfo.hasOffloadContext()
                                && ledgerInfo.getOffloadContext().isBookkeeperDeleted()
                                && (!oldLedgerInfo.hasOffloadContext() || !oldLedgerInfo.getOffloadContext()
                                .isBookkeeperDeleted())) {
                            log.info().attr("name", name)
                                    .attr("ledgerId", ledgerId)
                                    .log("Old ledger removed from bookkeeper"
                                            + " by offloader in source");
                            invalidateReadHandle(ledgerId);
                        }
                    }
                }
            }
        }
        if (newLedgerInfos.isEmpty()) {
            return;
        }
        LedgerInfo lastLedger = newLedgerInfos.lastEntry().getValue();
        long lastLedgerId = lastLedger.getLedgerId();
        if (lastLedgerId != currentSourceLedgerId && isOffloadedAndDeletedFromBookKeeper(lastLedger)) {
            if (currentLedger != null) {
                if (!newLedgerInfos.containsKey(currentSourceLedgerId)) {
                    ledgers.computeIfPresent(currentSourceLedgerId, (id, old) -> old.getEntries() == 0 ? null : old);
                }
                closeReadHandleAsync(currentLedger, log);
                currentLedger = null;
            }
            useOffloadedLedger(lastLedger, mlInfo.hasTerminatedPosition());
            currentLedgerEntries = 0;
            currentLedgerSize = 0;
            if (!state.isFenced()) {
                updateLedgersIdsComplete(null);
                maybeUpdateCursorBeforeTrimmingConsumedLedger();
            }
        } else if (lastLedgerId != currentSourceLedgerId) {
            ledgers.put(lastLedgerId, lastLedger);
            mbean.startDataLedgerOpenOp();
            AsyncCallback.OpenCallback opencb = (rc, lh, ctx1) -> executor.execute(() -> {
                        mbean.endDataLedgerOpenOp();
                        log.debug().attr("name", name).attr("ledgerId", lastLedgerId).log("Opened new source ledger");
                        if (offloadedWhileOpening(lastLedgerId, lh)) {
                            return;
                        }
                        if (rc == BKException.Code.OK) {
                            long entries = lh.getLastAddConfirmed() + 1;
                            LedgerInfo info = new LedgerInfo()
                                    .setLedgerId(lastLedgerId)
                                    .setEntries(entries)
                                    .setSize(lh.getLength())
                                    .setTimestamp(entries == 0 ? 0 : clock.millis());
                            ledgers.put(lastLedgerId, info);
                            // A source reload can replace an empty ledger without closing it in the metadata.
                            if (currentLedger != null) {
                                long previousId = currentLedger.getId();
                                if (previousId < lastLedgerId && !newLedgerInfos.containsKey(previousId)) {
                                    ledgers.computeIfPresent(previousId,
                                            (id, old) -> old.getEntries() == 0 ? null : old);
                                }
                            }
                            currentLedger = lh;
                            currentSourceLedgerId = lastLedgerId;
                            currentLedgerEntries = 0;
                            currentLedgerSize = 0;
                            initLastConfirmedEntry();
                            updateLedgersIdsComplete(null);
                            maybeUpdateCursorBeforeTrimmingConsumedLedger();
                        } else if (isNoSuchLedgerExistsException(rc)) {
                            log.warn().attr("name", name).attr("ledgerId", lastLedgerId).log("Source ledger not found");
                            ledgers.remove(lastLedgerId);
                        } else {
                            log.error().attr("name", name)
                                    .attr("ledgerId", lastLedgerId)
                                    .attr("errorMessage", BKException.getMessage(rc))
                                    .log("Failed to open source ledger");
                        }
                    });
            //open ledger in readonly mode.
            bookKeeper.newOpenLedgerOp()
                    .withRecovery(false)
                    .withLedgerId(lastLedgerId)
                    .withDigestType(config.getDigestType())
                    .withPassword(config.getPassword())
                    .withOrderingKey(name)
                    .execute()
                    .whenComplete((rh, ex) -> completeOpenCallback(log, lastLedgerId, opencb, rh, ex));
        }

        //handle old ledgers deleted.
        List<LedgerInfo> ledgersToDelete = new ArrayList<>(ledgers.headMap(newLedgerInfos.firstKey(), false).values());
        if (!ledgersToDelete.isEmpty()) {
            log.info().attr("name", name).attr("size", ledgersToDelete.size()).log("Ledgers deleted in source");
            try {
                advanceCursorsIfNecessary(ledgersToDelete);
            } catch (ManagedLedgerException.LedgerNotExistException e) {
                log.info().attr("name", name).log("First non deleted Ledger is not found, advanceCursors fails");
            }
            doDeleteLedgers(ledgersToDelete);
        }
    }


    @Override
    public synchronized void asyncClose(AsyncCallbacks.CloseCallback callback, Object ctx) {
        store.unwatchManagedLedgerInfo(sourceMLName, sourceManagedLedgerInfoCallback);
        super.asyncClose(callback, ctx);
    }

    @Override
    protected synchronized void updateLedgersIdsComplete(LedgerHandle originalCurrentLedger) {
        STATE_UPDATER.set(this, State.LedgerOpened);
        updateLastLedgerCreatedTimeAndScheduleRolloverTask();

        log.debug().attr("name", name)
                .attr("pendingMessages", pendingAddEntries.size())
                .log("Resending pending messages");

        createNewOpAddEntryForNewLedger();

        // Process all the pending addEntry requests
        for (OpAddEntry op : pendingAddEntries) {
            Position position = (Position) op.getCtx();
            if (position.getLedgerId() <= currentSourceLedgerId) {
                if (position.getLedgerId() == currentSourceLedgerId) {
                    op.setLedger(currentLedger);
                } else {
                    op.setLedger(null);
                }
                currentLedgerEntries = position.getEntryId();
                currentLedgerSize += op.data.readableBytes();
                op.initiateShadowWrite();
            } else {
                break;
            }
        }
    }

    @Override
    protected void updateLastLedgerCreatedTimeAndScheduleRolloverTask() {
        this.lastLedgerCreatedTimestamp = clock.millis();
    }

    /**
     * The current ledger of a shadow managed ledger belongs to the source managed ledger, and only the source rolls it
     * over. The shadow switches to the new ledger when the source lists it.
     */
    @Override
    public boolean checkInactiveLedgerAndRollOver() {
        return false;
    }

    /**
     * The ledgers listed by a shadow managed ledger belong to the source managed ledger. Trimming or deleting the
     * shadow managed ledger must only update its own metadata and leave the source ledgers untouched.
     */
    @Override
    protected boolean ownsLedgerData() {
        return false;
    }

    @Override
    boolean shouldCacheAddedEntry() {
        return false;
    }

    /**
     * A shadow managed ledger doesn't write its adds to BookKeeper, so they can't time out. Handling an add as timed
     * out would close the handle of the source's ledger and create a ledger that the source doesn't have.
     */
    @Override
    void scheduleAddTimeoutCheck() {
        // No check is needed
    }
}
