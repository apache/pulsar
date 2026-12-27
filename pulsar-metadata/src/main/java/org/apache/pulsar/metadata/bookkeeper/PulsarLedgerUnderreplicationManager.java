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
package org.apache.pulsar.metadata.bookkeeper;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.pulsar.metadata.bookkeeper.AbstractMetadataDriver.BLOCKING_CALL_TIMEOUT;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.CustomLog;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.conf.AbstractConfiguration;
import org.apache.bookkeeper.meta.LedgerUnderreplicationManager;
import org.apache.bookkeeper.meta.UnderreplicatedLedger;
import org.apache.bookkeeper.net.DNS;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks;
import org.apache.bookkeeper.proto.CheckAllLedgersFormat;
import org.apache.bookkeeper.proto.LedgerRereplicationLayoutFormat;
import org.apache.bookkeeper.proto.LockDataFormat;
import org.apache.bookkeeper.proto.PlacementPolicyCheckFormat;
import org.apache.bookkeeper.proto.ReplicasCheckFormat;
import org.apache.bookkeeper.proto.UnderreplicatedLedgerFormat;
import org.apache.bookkeeper.replication.ReplicationEnableCb;
import org.apache.bookkeeper.replication.ReplicationException;
import org.apache.bookkeeper.util.BookKeeperConstants;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.metadata.impl.oxia.OxiaMetadataStore;
import org.apache.zookeeper.KeeperException;

@CustomLog
public class PulsarLedgerUnderreplicationManager implements LedgerUnderreplicationManager {
    static final String LAYOUT = "BASIC";

    static final int LAYOUT_VERSION = 1;

    private static final byte[] LOCK_DATA = getLockData();

    private static class Lock {
        private final String lockPath;
        private final Optional<Long> ledgerNodeVersion;
        private final byte[] lockData;
        private final AtomicReference<CompletableFuture<Void>> releaseFuture = new AtomicReference<>();

        Lock(String lockPath, Optional<Long> ledgerNodeVersion, byte[] lockData) {
            this.lockPath = lockPath;
            this.ledgerNodeVersion = ledgerNodeVersion;
            this.lockData = lockData;
        }

        String getLockPath() {
            return lockPath;
        }

        Optional<Long> getLedgerNodeVersion() {
            return ledgerNodeVersion;
        }
    }

    private final Map<Long, Lock> heldLocks = new ConcurrentHashMap<>();

    private static final Pattern ID_EXTRACTION_PATTERN = Pattern.compile("urL(\\d+)$");

    @SuppressWarnings("rawtypes")
    private final AbstractConfiguration conf;
    private final String basePath;
    private final String urLedgerPath;
    private final String urLockPath;
    private final String layoutPath;
    private final String lostBookieRecoveryDelayPath;
    private final String replicationDisablePath;
    private final String checkAllLedgersCtimePath;
    private final String placementPolicyCheckCtimePath;
    private final String replicasCheckCtimePath;

    private final MetadataStoreExtended store;
    private final Runnable cancelListener;
    private final Runnable cancelSessionListener;

    private final List<BookkeeperInternalCallbacks.GenericCallback<Void>> replicationEnabledCallbacks =
            new ArrayList<>();
    // Those of replicationEnabledCallbacks whose registration read that the replication is disabled. Only these are
    // called by the check after a reconnection. Guarded by replicationEnabledCallbacks.
    private final List<BookkeeperInternalCallbacks.GenericCallback<Void>> waitingReplicationEnabledCallbacks =
            new ArrayList<>();
    private final List<BookkeeperInternalCallbacks.GenericCallback<Void>> lostBookieRecoveryDelayCallbacks =
            new ArrayList<>();

    // Registered callbacks can perform synchronous metadata-store reads, so run them on a dedicated
    // single-threaded executor instead of the metadata-store notification thread (and outside the lock).
    private final ScheduledExecutorService notificationCallbackExecutor =
            Executors.newSingleThreadScheduledExecutor(
                    new DefaultThreadFactory("pulsar-underreplication-notification"));

    // Identifies the check that the last connected event started, so that an earlier one isn't retried anymore
    private volatile Backoff replicationEnabledCheckBackoff;

    private static class PulsarUnderreplicatedLedger extends UnderreplicatedLedger {
        PulsarUnderreplicatedLedger(long ledgerId) {
            super(ledgerId);
        }

        @Override
        protected void setCtime(long ctime) {
            super.setCtime(ctime);
        }

        @Override
        protected void setReplicaList(List<String> replicaList) {
            super.setReplicaList(replicaList);
        }
    }

    public PulsarLedgerUnderreplicationManager(AbstractConfiguration<?> conf, MetadataStoreExtended store,
                                               String ledgerRootPath)
            throws ReplicationException.CompatibilityException {
        this.conf = conf;
        this.basePath = getBasePath(ledgerRootPath);
        layoutPath = basePath + '/' + BookKeeperConstants.LAYOUT_ZNODE;
        urLedgerPath = basePath + BookKeeperConstants.DEFAULT_ZK_LEDGERS_ROOT_PATH;
        urLockPath = basePath + '/' + BookKeeperConstants.UNDER_REPLICATION_LOCK;
        lostBookieRecoveryDelayPath = basePath + '/' + BookKeeperConstants.LOSTBOOKIERECOVERYDELAY_NODE;
        replicationDisablePath = basePath + '/' + BookKeeperConstants.DISABLE_NODE;
        checkAllLedgersCtimePath = basePath + '/' + BookKeeperConstants.CHECK_ALL_LEDGERS_CTIME;
        placementPolicyCheckCtimePath = basePath + '/' + BookKeeperConstants.PLACEMENT_POLICY_CHECK_CTIME;
        replicasCheckCtimePath = basePath + '/' + BookKeeperConstants.REPLICAS_CHECK_CTIME;

        this.store = store;
        cancelListener = store.registerCancellableListener(this::handleNotification);

        checkLayout();
        cancelSessionListener = store.registerCancellableSessionListener(this::handleSessionEvent);
    }

    static String getBasePath(String rootPath) {
        return String.format("%s/%s", rootPath, BookKeeperConstants.UNDER_REPLICATION_NODE);
    }

    static String getUrLockPath(String rootPath) {
        return String.format("%s/%s", getBasePath(rootPath), BookKeeperConstants.UNDER_REPLICATION_LOCK);
    }

    public static byte[] getLockData() {
        LockDataFormat lockData = new LockDataFormat();
        try {
            lockData.setBookieId(DNS.getDefaultHost("default"));
        } catch (UnknownHostException uhe) {
            // if we cant get the address, ignore. it's optional
            // in the data structure in any case
        }
        return lockData.toTextFormat().getBytes(UTF_8);
    }

    private void checkLayout() throws ReplicationException.CompatibilityException {
        while (true) {
            if (!store.exists(layoutPath).join()) {
                LedgerRereplicationLayoutFormat layoutFormat = new LedgerRereplicationLayoutFormat();
                layoutFormat.setType(LAYOUT).setVersion(LAYOUT_VERSION);
                try {
                    store.put(layoutPath, layoutFormat.toTextFormat().getBytes(UTF_8), Optional.of(-1L)).get();
                } catch (ExecutionException | InterruptedException e) {
                    if (!(e.getCause() instanceof MetadataStoreException.BadVersionException)) {
                        throw new RuntimeException(e);
                    }
                }
            } else {
                byte[] layoutData = store.get(layoutPath).join().get().getValue();

                LedgerRereplicationLayoutFormat layout = new LedgerRereplicationLayoutFormat();

                try {
                    layout.parseFromTextFormat(layoutData);
                    if (!layout.getType().equals(LAYOUT)
                            || layout.getVersion() != LAYOUT_VERSION) {
                        throw new ReplicationException.CompatibilityException(
                                "Incompatible layout found (" + LAYOUT + ":" + LAYOUT_VERSION + ")");
                    }
                } catch (RuntimeException pe) {
                    throw new ReplicationException.CompatibilityException(
                            "Invalid data found", pe);
                }
                break;
            }
        }
    }

    private long getLedgerId(String path) throws NumberFormatException {
        Matcher m = ID_EXTRACTION_PATTERN.matcher(path);
        if (m.find()) {
            return Long.parseLong(m.group(1));
        } else {
            throw new NumberFormatException("Couldn't find ledgerid in path");
        }
    }

    private static String getParentPath(String base, long ledgerId) {
        String subdir1 = String.format("%04x", ledgerId >> 48 & 0xffff);
        String subdir2 = String.format("%04x", ledgerId >> 32 & 0xffff);
        String subdir3 = String.format("%04x", ledgerId >> 16 & 0xffff);
        String subdir4 = String.format("%04x", ledgerId & 0xffff);

        return String.format("%s/%s/%s/%s/%s",
                base, subdir1, subdir2, subdir3, subdir4);
    }

    public static String getUrLedgerPath(String base, long ledgerId) {
        return String.format("%s/urL%010d", getParentPath(base, ledgerId), ledgerId);
    }

    public static String getUrLedgerLockPath(String base, long ledgerId) {
        return String.format("%s/urL%010d", base, ledgerId);
    }

    private String getUrLedgerPath(long ledgerId) {
        return getUrLedgerPath(urLedgerPath, ledgerId);
    }

    private void handleNotification(Notification n) {
        if (n.getPath().startsWith(basePath)) {
            synchronized (this) {
                // Notify that there were some changes on the under-replicated z-nodes
                notifyAll();
                if (lostBookieRecoveryDelayPath.equals(n.getPath())) {
                    final List<BookkeeperInternalCallbacks.GenericCallback<Void>> callbackList;
                    synchronized (lostBookieRecoveryDelayCallbacks) {
                        callbackList = new ArrayList<>(lostBookieRecoveryDelayCallbacks);
                        lostBookieRecoveryDelayCallbacks.clear();
                    }
                    notificationCallbackExecutor.execute(() -> {
                        for (BookkeeperInternalCallbacks.GenericCallback<Void> callback : callbackList) {
                            try {
                                callback.operationComplete(0, null);
                            } catch (Exception e) {
                                log.warn().exception(e).log("lostBookieRecoveryDelayCallbacks handle error");
                            }
                        }
                    });
                    return;
                }
                if (replicationDisablePath.equals(n.getPath()) && n.getType() == NotificationType.Deleted) {
                    log.info("LedgerReplication is enabled externally through MetadataStore,"
                            + " since DISABLE_NODE ZNode is deleted");
                    final List<BookkeeperInternalCallbacks.GenericCallback<Void>> callbackList;
                    synchronized (replicationEnabledCallbacks) {
                        callbackList = new ArrayList<>(replicationEnabledCallbacks);
                        replicationEnabledCallbacks.clear();
                        waitingReplicationEnabledCallbacks.clear();
                    }
                    callReplicationEnabledCallbacks(callbackList);
                }
            }
        }
    }

    private void handleSessionEvent(SessionEvent event) {
        if (event.isConnected()) {
            startReplicationEnabledCheck();
        }
    }

    private void startReplicationEnabledCheck() {
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofSeconds(1)).maxBackoff(Duration.ofSeconds(30)).build();
        replicationEnabledCheckBackoff = backoff;
        checkReplicationEnabledWhileDisconnected(backoff);
    }

    /**
     * The replication may have been enabled while disconnected, and ZooKeeper doesn't send the notifications that
     * were missed, even if the session is still the same.
     */
    private void checkReplicationEnabledWhileDisconnected(Backoff backoff) {
        if (backoff != replicationEnabledCheckBackoff) {
            return;
        }
        // Only the callbacks that are waiting before the read are called for its result. The replication may be
        // disabled again before the result is processed, and a callback registered then has to wait.
        final List<BookkeeperInternalCallbacks.GenericCallback<Void>> waiting;
        synchronized (replicationEnabledCallbacks) {
            waiting = new ArrayList<>(waitingReplicationEnabledCallbacks);
        }
        if (waiting.isEmpty()) {
            return;
        }
        store.exists(replicationDisablePath).whenComplete((disabled, ex) -> {
            if (ex != null) {
                // Without a retry, the callbacks would wait until the next reconnection
                long delayMillis = backoff.next().toMillis();
                try {
                    notificationCallbackExecutor.schedule(() -> checkReplicationEnabledWhileDisconnected(backoff),
                            delayMillis, MILLISECONDS);
                    log.warn().attr("retryInMillis", delayMillis).exception(ex)
                            .log("Failed to check whether LedgerReplication was enabled while disconnected. Retrying.");
                } catch (RejectedExecutionException closed) {
                    // The manager was closed
                }
            } else if (!disabled) {
                final List<BookkeeperInternalCallbacks.GenericCallback<Void>> callbackList = new ArrayList<>();
                synchronized (replicationEnabledCallbacks) {
                    for (BookkeeperInternalCallbacks.GenericCallback<Void> callback : waiting) {
                        // Unless a notification has called it since the read started
                        if (waitingReplicationEnabledCallbacks.remove(callback)) {
                            replicationEnabledCallbacks.remove(callback);
                            callbackList.add(callback);
                        }
                    }
                }
                if (!callbackList.isEmpty()) {
                    log.info("LedgerReplication was enabled while disconnected from the metadata store");
                    callReplicationEnabledCallbacks(callbackList);
                }
            }
        });
    }

    private void callReplicationEnabledCallbacks(
            List<BookkeeperInternalCallbacks.GenericCallback<Void>> callbackList) {
        notificationCallbackExecutor.execute(() -> {
            for (BookkeeperInternalCallbacks.GenericCallback<Void> callback : callbackList) {
                try {
                    callback.operationComplete(0, null);
                } catch (Exception e) {
                    log.warn().exception(e).log("replicationEnabledCallbacks handle error");
                }
            }
        });
    }

    @Override
    public UnderreplicatedLedger getLedgerUnreplicationInfo(long ledgerId)
            throws ReplicationException.UnavailableException {
        try {
            String path = getUrLedgerPath(ledgerId);

            Optional<GetResult> optRes = store.get(path).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            if (!optRes.isPresent()) {
                log.debug().attr("ledgerId", ledgerId).log("Ledger is not marked underreplicated");
                return null;
            }

            byte[] data = optRes.get().getValue();

            UnderreplicatedLedgerFormat underreplicatedLedgerFormat = new UnderreplicatedLedgerFormat();

            underreplicatedLedgerFormat.parseFromTextFormat(data);
            PulsarUnderreplicatedLedger underreplicatedLedger = new PulsarUnderreplicatedLedger(ledgerId);
            List<String> replicaList = underreplicatedLedgerFormat.getReplicasList();
            long ctime = (underreplicatedLedgerFormat.hasCtime() ? underreplicatedLedgerFormat.getCtime()
                    : UnderreplicatedLedger.UNASSIGNED_CTIME);
            underreplicatedLedger.setCtime(ctime);
            underreplicatedLedger.setReplicaList(replicaList);
            return underreplicatedLedger;
        } catch (ExecutionException | TimeoutException ee) {
            throw new ReplicationException.UnavailableException("Error contacting with metadata store", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while connecting metadata store", ie);
        } catch (RuntimeException pe) {
            throw new ReplicationException.UnavailableException("Error parsing proto message", pe);
        }
    }

    @Override
    public CompletableFuture<Void> markLedgerUnderreplicatedAsync(long ledgerId, Collection<String> missingReplicas) {
        log.debug().attr("ledgerId", ledgerId).attr("missingReplicas", missingReplicas)
                .log("markLedgerUnderreplicated");
        final String path = getUrLedgerPath(ledgerId);
        final CompletableFuture<Void> createFuture = new CompletableFuture<>();
        tryMarkLedgerUnderreplicatedAsync(path, missingReplicas, createFuture);
        return createFuture;
    }

    private void tryMarkLedgerUnderreplicatedAsync(final String path,
                                                   final Collection<String> missingReplicas,
                                                   final CompletableFuture<Void> finalFuture) {
        final UnderreplicatedLedgerFormat builder = new UnderreplicatedLedgerFormat();
        if (conf.getStoreSystemTimeAsLedgerUnderreplicatedMarkTime()) {
            builder.setCtime(System.currentTimeMillis());
        }
        missingReplicas.forEach(builder::addReplica);
        final byte[] urLedgerData = builder.toTextFormat().getBytes(UTF_8);
        store.put(path, urLedgerData, Optional.of(-1L))
                .thenRun(() -> {
                    FutureUtils.complete(finalFuture, null);
                }).exceptionally(ex -> {
                    if (ex.getCause() instanceof MetadataStoreException.BadVersionException) {
                        // we need to handle the case where the ledger has been marked as underreplicated
                        handleLedgerUnderreplicatedAlreadyMarked(path, missingReplicas, finalFuture);
                    } else {
                        FutureUtils.completeExceptionally(finalFuture, ex);
                    }
                    return null;
                });
    }


    private void handleLedgerUnderreplicatedAlreadyMarked(final String path,
                                                          final Collection<String> missingReplicas,
                                                          final CompletableFuture<Void> finalFuture) {
        // get the existing underreplicated ledger data
        store.get(path).thenAccept(optRes -> {
            if (!optRes.isPresent()) {
                tryMarkLedgerUnderreplicatedAsync(path, missingReplicas, finalFuture);
                return;
            }

            byte[] existingUrLedgerData = optRes.get().getValue();

            // deserialize existing underreplicated ledger data
            final UnderreplicatedLedgerFormat builder = new UnderreplicatedLedgerFormat();
            try {
                builder.parseFromTextFormat(existingUrLedgerData);
            } catch (RuntimeException e) {
                // corrupted metadata in zookeeper
                FutureUtils.completeExceptionally(finalFuture,
                        new ReplicationException.UnavailableException(
                                "Invalid underreplicated ledger data for ledger " + path, e));
                return;
            }
            boolean replicaAdded = false;
            for (String missingReplica : missingReplicas) {
                if (builder.getReplicasList().contains(missingReplica)) {
                    continue;
                } else {
                    builder.addReplica(missingReplica);
                    replicaAdded = true;
                }
            }
            if (!replicaAdded) { // no new missing replica is added
                FutureUtils.complete(finalFuture, null);
                return;
            }
            if (conf.getStoreSystemTimeAsLedgerUnderreplicatedMarkTime()) {
                builder.setCtime(System.currentTimeMillis());
            }
            final byte[] newUrLedgerData = builder.toTextFormat().getBytes(UTF_8);

            store.put(path, newUrLedgerData, Optional.of(optRes.get().getStat().getVersion()))
                    .thenRun(() -> {
                        FutureUtils.complete(finalFuture, null);
                    }).exceptionally(ex -> {
                        FutureUtils.completeExceptionally(finalFuture, ex);
                        return null;
                    });
        }).exceptionally(ex -> {
            FutureUtils.completeExceptionally(finalFuture, ex);
            return null;
        });
    }

    @Override
    public void acquireUnderreplicatedLedger(long ledgerId) throws ReplicationException {
        try {
            // Explicit acquisition holds only the lock, without claiming an underreplication record version.
            internalAcquireUnderreplicatedLedger(ledgerId, Optional.empty());
        } catch (ExecutionException | TimeoutException | InterruptedException e) {
            throw new ReplicationException.UnavailableException("Failed to acuire under-replicated ledger", e);
        }
    }

    private void internalAcquireUnderreplicatedLedger(long ledgerId, Optional<Long> ledgerNodeVersion)
            throws ExecutionException,
            InterruptedException, TimeoutException {
        String lockPath = getUrLedgerLockPath(urLockPath, ledgerId);
        // Text-format comments are ignored by BookKeeper readers. Preserve the worker id while
        // distinguishing acquisitions made by managers sharing a store session, including after migration.
        byte[] lockData = (new String(LOCK_DATA, UTF_8) + "\n# lock-id: " + UUID.randomUUID() + "\n").getBytes(UTF_8);
        store.put(lockPath, lockData, Optional.of(-1L), EnumSet.of(CreateOption.Ephemeral))
                .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
        // SessionLost can be provisional or signal migration with surviving ephemeral nodes.
        // Always retain successful acquisitions; cleanup verifies the actual node's identity.
        heldLocks.put(ledgerId, new Lock(lockPath, ledgerNodeVersion, lockData));
    }

    @Override
    public void markLedgerReplicated(long ledgerId) throws ReplicationException.UnavailableException {
        log.debug().attr("ledgerId", ledgerId).log("markLedgerReplicated");
        try {
            Lock l = heldLocks.get(ledgerId);
            Optional<GetResult> currentLock = l == null ? Optional.empty()
                    : store.get(l.getLockPath()).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            if (l != null && l.getLedgerNodeVersion().isPresent() && currentLock.isPresent()
                    && ownsLock(ledgerId, l, currentLock.get())) {
                store.delete(getUrLedgerPath(ledgerId), l.getLedgerNodeVersion())
                        .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
                if (store instanceof ZKMetadataStore
                        || store instanceof DualMetadataStore
                        || store instanceof OxiaMetadataStore) {
                    try {
                        // clean up the hierarchy
                        String[] parts = getUrLedgerPath(ledgerId).split("/");
                        for (int i = 1; i <= 4; i++) {
                            String[] p = Arrays.copyOf(parts, parts.length - i);
                            String path = Joiner.on("/").join(p);
                            Optional<GetResult> getResult = store.get(path).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
                            if (getResult.isPresent()) {
                                store.delete(path, Optional.of(getResult.get().getStat().getVersion()))
                                        .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
                            }
                        }
                    } catch (ExecutionException ee) {
                        // This can happen when cleaning up the hierarchy.
                        // It's safe to ignore, it simply means another
                        // ledger in the same hierarchy has been marked as
                        // underreplicated.
                        // Oxia raises NotEmptyException directly; ZK wraps
                        // KeeperException.NotEmptyException inside a MetadataStoreException.
                        boolean isNotEmpty =
                                ee.getCause() instanceof MetadataStoreException.NotEmptyException
                                || (ee.getCause() instanceof MetadataStoreException
                                        && ee.getCause().getCause()
                                                instanceof KeeperException.NotEmptyException);
                        if (!isNotEmpty) {
                            log.warn().exception(ee).log("Error deleting underreplicated ledger parent node");
                        }
                    }
                }
            }
        } catch (ExecutionException ee) {
            if (ee.getCause() instanceof MetadataStoreException.NotFoundException) {
                // this is ok
            } else if (ee.getCause() instanceof MetadataStoreException.BadVersionException) {
                // if this is the case, some has marked the ledger
                // for rereplication again. Leave the underreplicated
                // znode in place, so the ledger is checked.
            } else {
                log.error().exception(ee).log("Error deleting underreplicated ledger node");
                throw new ReplicationException.UnavailableException("Error contacting metadata store", ee);
            }
        } catch (TimeoutException ex) {
            throw new ReplicationException.UnavailableException("Error contacting metadata store", ex);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting metadata store", ie);
        } finally {
            releaseUnderreplicatedLedger(ledgerId);
        }
    }

    /**
     * Get a list of all the underreplicated ledgers which have been
     * marked for rereplication, filtered by the predicate on the replicas list.
     *
     * <p>Replicas list of an underreplicated ledger is the list of the bookies which are part of
     * the ensemble of this ledger and are currently unavailable/down.
     *
     * @param predicate filter to use while listing under replicated ledgers. 'null' if filtering is not required.
     * @return an iterator which returns underreplicated ledgers.
     */
    @Override
    public Iterator<UnderreplicatedLedger> listLedgersToRereplicate(final Predicate<List<String>> predicate) {
        final Queue<String> queue = new LinkedList<>();
        queue.add(urLedgerPath);

        return new Iterator<UnderreplicatedLedger>() {
            final Queue<UnderreplicatedLedger> curBatch = new LinkedList<>();

            @Override
            public void remove() {
                throw new UnsupportedOperationException();
            }

            @Override
            public boolean hasNext() {
                if (curBatch.size() > 0) {
                    return true;
                }

                while (queue.size() > 0 && curBatch.size() == 0) {
                    String parent = queue.remove();
                    try {
                        for (String c : store.getChildren(parent).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS)) {
                            String child = parent + "/" + c;
                            if (c.startsWith("urL")) {
                                long ledgerId = getLedgerId(child);
                                UnderreplicatedLedger underreplicatedLedger = getLedgerUnreplicationInfo(ledgerId);
                                if (underreplicatedLedger != null) {
                                    List<String> replicaList = underreplicatedLedger.getReplicaList();
                                    if ((predicate == null) || predicate.test(replicaList)) {
                                        curBatch.add(underreplicatedLedger);
                                    }
                                }
                            } else {
                                queue.add(child);
                            }
                        }
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return false;
                    } catch (Exception e) {
                        throw new RuntimeException("Error reading list", e);
                    }
                }
                return curBatch.size() > 0;
            }

            @Override
            public UnderreplicatedLedger next() {
                assert curBatch.size() > 0;
                return curBatch.remove();
            }
        };
    }

    private long getLedgerToRereplicateFromHierarchy(String parent, long depth)
            throws ExecutionException, InterruptedException, TimeoutException {
        if (depth == 4) {
            List<String> children = new ArrayList<>(store.getChildren(parent)
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS));
            Collections.shuffle(children);

            while (!children.isEmpty()) {
                String tryChild = children.get(0);
                try {
                    List<String> locks = store.getChildren(urLockPath).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
                    if (locks.contains(tryChild)) {
                        children.remove(tryChild);
                        continue;
                    }

                    Optional<GetResult> optRes = store.get(parent + "/" + tryChild)
                            .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
                    if (!optRes.isPresent()) {
                        log.debug().attr("path", parent + "/" + tryChild).log("Node doesn't exist");
                        children.remove(tryChild);
                        continue;
                    }

                    long ledgerId = getLedgerId(tryChild);
                    internalAcquireUnderreplicatedLedger(ledgerId, Optional.of(optRes.get().getStat().getVersion()));
                    return ledgerId;
                } catch (ExecutionException ee) {
                    if (ee.getCause() instanceof MetadataStoreException.BadVersionException) {
                        // If we fail to acquire the lock because it's already taken, we should simply try with
                        // another ledger
                        children.remove(tryChild);
                    } else {
                        throw ee;
                    }
                } catch (NumberFormatException nfe) {
                    children.remove(tryChild);
                }
            }
            return -1;
        }

        List<String> children = new ArrayList<>(store.getChildren(parent).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS));
        Collections.shuffle(children);

        while (children.size() > 0) {
            String tryChild = children.get(0);
            String tryPath = parent + "/" + tryChild;
            long ledger = getLedgerToRereplicateFromHierarchy(tryPath, depth + 1);
            if (ledger != -1) {
                return ledger;
            }
            children.remove(tryChild);
        }
        return -1;
    }


    @Override
    public long pollLedgerToRereplicate() throws ReplicationException.UnavailableException {
        log.debug("pollLedgerToRereplicate()");
        try {
            return getLedgerToRereplicateFromHierarchy(urLedgerPath, 0);
        } catch (ExecutionException | TimeoutException ee) {
            throw new ReplicationException.UnavailableException("Error contacting metadata store", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while connecting metadata store", ie);
        }
    }

    @Override
    public long getLedgerToRereplicate() throws ReplicationException.UnavailableException {
        log.debug("getLedgerToRereplicate()");
        while (true) {
            try {
                waitIfLedgerReplicationDisabled();

                long ledger = getLedgerToRereplicateFromHierarchy(urLedgerPath, 0);
                if (ledger != -1) {
                    return ledger;
                }

                synchronized (this) {
                    // nothing found, wait for a watcher to trigger
                    this.wait(1000);
                }
            } catch (ExecutionException | TimeoutException ee) {
                throw new ReplicationException.UnavailableException("Error contacting metadata store", ee);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new ReplicationException.UnavailableException("Interrupted while connecting metadata store", ie);
            }
        }
    }

    private void waitIfLedgerReplicationDisabled() throws ReplicationException.UnavailableException,
            InterruptedException {
        ReplicationEnableCb cb = new ReplicationEnableCb();
        if (!this.isLedgerReplicationEnabled()) {
            this.notifyLedgerReplicationEnabled(cb);
            cb.await();
        }
    }

    @Override
    public void releaseUnderreplicatedLedger(long ledgerId) throws ReplicationException.UnavailableException {
        releaseUnderreplicatedLedger(ledgerId, BLOCKING_CALL_TIMEOUT, MILLISECONDS);
    }

    @VisibleForTesting
    void releaseUnderreplicatedLedger(long ledgerId, long timeout, TimeUnit timeoutUnit)
            throws ReplicationException.UnavailableException {
        log.debug().attr("ledgerId", ledgerId).log("releaseLedger");
        Lock l = heldLocks.get(ledgerId);
        try {
            if (l != null) {
                releaseLock(ledgerId, l).get(timeout, timeoutUnit);
            }
        } catch (ExecutionException ee) {
            if (ee.getCause() instanceof MetadataStoreException.NotFoundException) {
                // this is ok
            } else {
                log.error().exception(ee).log("Error deleting underreplicated ledger lock");
                throw new ReplicationException.UnavailableException("Error contacting metadata store", ee);
            }
        } catch (TimeoutException ex) {
            throw new ReplicationException.UnavailableException("Error contacting metadata store", ex);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while connecting metadata store", ie);
        }
        if (l != null) {
            heldLocks.remove(ledgerId, l);
        }
    }

    private CompletableFuture<Void> releaseLock(long ledgerId, Lock lock) {
        if (heldLocks.get(ledgerId) != lock) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> existingRelease = lock.releaseFuture.compareAndExchange(null, result);
        if (existingRelease != null) {
            return existingRelease;
        }

        // A timed-out or interrupted wait does not cancel the delete. Reuse its outcome instead
        // of sending another delete, which could target a lock acquired by a different manager.
        MigrationPhase migrationPhase = getStoreMigrationPhase();
        FutureUtil.supplySafely(() -> {
                    if (migrationPhase == MigrationPhase.PREPARATION || migrationPhase == MigrationPhase.COPYING) {
                        return CompletableFuture.<Optional<GetResult>>failedFuture(
                                new MetadataStoreException("Metadata migration is in progress; retry lock cleanup"));
                    }
                    return store.get(lock.getLockPath());
                })
                .thenCompose(existing -> {
                    if (getStoreMigrationPhase() != migrationPhase) {
                        return CompletableFuture.<Void>failedFuture(
                                new MetadataStoreException("Metadata migration changed during lock cleanup; retry"));
                    }
                    if (existing.isEmpty() || !ownsLock(ledgerId, lock, existing.get())) {
                        if (migrationPhase == MigrationPhase.FAILED && store instanceof DualMetadataStore dualStore) {
                            // Only the target copy may still belong to this acquisition. Preserve the current source.
                            return dualStore.deleteEphemeral(lock.getLockPath(), lock.lockData, Optional.empty());
                        }
                        return CompletableFuture.<Void>completedFuture(null);
                    }
                    // Ownership is checked by the read, not atomically by the delete. ZooKeeper, Memory and
                    // RocksDB reuse versions when nodes are recreated, so a replacement between these two
                    // operations can still be deleted. Oxia's unique versions fence that replacement.
                    long version = existing.get().getStat().getVersion();
                    if (store instanceof DualMetadataStore dualStore) {
                        return dualStore.deleteEphemeral(lock.getLockPath(), lock.lockData, Optional.of(version));
                    }
                    return store.delete(lock.getLockPath(), Optional.of(version));
                })
                .whenComplete((ignored, error) -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(error);
                    if (cause == null || cause instanceof MetadataStoreException.NotFoundException) {
                        heldLocks.remove(ledgerId, lock);
                        result.complete(null);
                    } else {
                        // Once the operation has completed, retry with a fresh ownership read.
                        // The acquisition id also distinguishes nodes recreated after an ambiguous failure.
                        // In particular, a version conflict can leave our node present after migration or an update.
                        lock.releaseFuture.compareAndSet(result, null);
                        result.completeExceptionally(cause);
                    }
                });
        return result;
    }

    private MigrationPhase getStoreMigrationPhase() {
        return store instanceof DualMetadataStore dualStore
                ? dualStore.getMigrationPhase() : MigrationPhase.NOT_STARTED;
    }

    private boolean ownsLock(long ledgerId, Lock lock, GetResult current) {
        return heldLocks.get(ledgerId) == lock && current.getStat().isCreatedBySelf()
                && Arrays.equals(current.getValue(), lock.lockData);
    }

    @Override
    public void close() throws ReplicationException.UnavailableException {
        close(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
    }

    @VisibleForTesting
    void close(long timeout, TimeUnit timeoutUnit) throws ReplicationException.UnavailableException {
        log.debug("close()");
        cancelListener.run();
        cancelSessionListener.run();
        notificationCallbackExecutor.shutdownNow();

        Map<Long, Lock> locks = Map.copyOf(heldLocks);
        List<CompletableFuture<Throwable>> deleteResults = new ArrayList<>(locks.size());
        for (Map.Entry<Long, Lock> entry : locks.entrySet()) {
            // releaseLock() verifies ownership before deleting and drops the held lock once it is gone.
            deleteResults.add(FutureUtil.supplySafely(() -> releaseLock(entry.getKey(), entry.getValue()))
                    .handle((__, error) -> {
                        Throwable cause = FutureUtil.unwrapCompletionException(error);
                        if (cause == null || cause instanceof MetadataStoreException.NotFoundException) {
                            return null;
                        }
                        log.warn().attr("ledgerId", entry.getKey()).attr("lockPath", entry.getValue().getLockPath())
                                .exception(cause).log("Error deleting underreplicated ledger lock");
                        return new ExecutionException(cause);
                    }));
        }

        try {
            FutureUtil.waitForAll(deleteResults).get(timeout, timeoutUnit);
        } catch (TimeoutException timeoutException) {
            var timeoutFailure = new ReplicationException.UnavailableException(
                    "Timed out while deleting underreplicated ledger locks", timeoutException);
            ReplicationException.UnavailableException completedFailures = collectDeleteFailures(deleteResults);
            if (completedFailures != null) {
                timeoutFailure.addSuppressed(completedFailures);
            }
            throw timeoutFailure;
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            var interruptedFailure = new ReplicationException.UnavailableException(
                    "Interrupted while deleting underreplicated ledger locks", interruptedException);
            ReplicationException.UnavailableException completedFailures = collectDeleteFailures(deleteResults);
            if (completedFailures != null) {
                interruptedFailure.addSuppressed(completedFailures);
            }
            throw interruptedFailure;
        } catch (ExecutionException executionException) {
            throw new ReplicationException.UnavailableException(
                    "Error deleting underreplicated ledger locks", executionException);
        }

        ReplicationException.UnavailableException failure = collectDeleteFailures(deleteResults);
        if (failure != null) {
            throw failure;
        }
    }

    private static ReplicationException.UnavailableException collectDeleteFailures(
            Collection<CompletableFuture<Throwable>> deleteResults) {
        ReplicationException.UnavailableException failure = null;
        for (CompletableFuture<Throwable> deleteResult : deleteResults) {
            if (!deleteResult.isDone()) {
                continue;
            }
            Throwable error = deleteResult.getNow(null);
            if (error != null) {
                if (failure == null) {
                    failure = new ReplicationException.UnavailableException(
                            "Error contacting metadata store", error);
                } else {
                    failure.addSuppressed(error);
                }
            }
        }
        return failure;
    }

    @Override
    public void disableLedgerReplication()
            throws ReplicationException.UnavailableException {
        log.debug("disableLedgerReplication()");
        try {
            store.put(replicationDisablePath, "".getBytes(UTF_8), Optional.of(-1L))
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            log.info("Auto ledger re-replication is disabled!");
        } catch (ExecutionException | TimeoutException ee) {
            log.error().exception(ee).log("Exception while stopping auto ledger re-replication");
            throw new ReplicationException.UnavailableException(
                    "Exception while stopping auto ledger re-replication", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException(
                    "Interrupted while stopping auto ledger re-replication", ie);
        }
    }

    @Override
    public void enableLedgerReplication()
            throws ReplicationException.UnavailableException {
        log.debug("enableLedgerReplication()");
        try {
            store.delete(replicationDisablePath, Optional.empty())
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            log.info("Resuming automatic ledger re-replication");
        } catch (ExecutionException | TimeoutException ee) {
            log.error().exception(ee).log("Exception while resuming ledger replication");
            throw new ReplicationException.UnavailableException(
                    "Exception while resuming auto ledger re-replication", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException(
                    "Interrupted while resuming auto ledger re-replication", ie);
        }
    }

    @Override
    public boolean isLedgerReplicationEnabled()
            throws ReplicationException.UnavailableException {
        log.debug("isLedgerReplicationEnabled()");
        try {
            return !store.exists(replicationDisablePath)
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
        } catch (ExecutionException | TimeoutException ee) {
            log.error().exception(ee).log("Error while checking the state of ledger re-replication");
            throw new ReplicationException.UnavailableException(
                    "Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException(
                    "Interrupted while contacting zookeeper", ie);
        }
    }

    @Override
    public void notifyLedgerReplicationEnabled(final BookkeeperInternalCallbacks.GenericCallback<Void> cb)
            throws ReplicationException.UnavailableException {
        log.debug("notifyLedgerReplicationEnabled()");
        synchronized (replicationEnabledCallbacks) {
            replicationEnabledCallbacks.add(cb);
        }
        // Replaced when the store is connected again
        Backoff checkBeforeRead = replicationEnabledCheckBackoff;
        try {
            if (!store.exists(replicationDisablePath)
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS)) {
                log.info("LedgerReplication is enabled externally through metadata store,"
                        + " since DISABLE_NODE node is deleted");
                cb.operationComplete(0, null);
                return;
            }
        } catch (ExecutionException | TimeoutException ee) {
            log.error().exception(ee).log("Error while checking the state of ledger re-replication");
            throw new ReplicationException.UnavailableException(
                    "Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException(
                    "Interrupted while contacting zookeeper", ie);
        }
        boolean connectedAgain;
        synchronized (replicationEnabledCallbacks) {
            if (!replicationEnabledCallbacks.contains(cb)) {
                // A notification has called it during the read
                return;
            }
            waitingReplicationEnabledCallbacks.add(cb);
            connectedAgain = checkBeforeRead != replicationEnabledCheckBackoff;
        }
        if (connectedAgain) {
            // The check for that connection didn't include this callback, and the replication may have been enabled
            // after the read
            startReplicationEnabledCheck();
        }
    }

    /**
     * Check whether the ledger is being replicated by any bookie.
     */
    @Override
    public boolean isLedgerBeingReplicated(long ledgerId) throws ReplicationException {
        try {
            return store.exists(getUrLedgerLockPath(urLockPath, ledgerId)).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
        } catch (Exception e) {
            throw new ReplicationException.UnavailableException("Failed to check if ledger is beinge replicated", e);
        }
    }

    @Override
    public boolean initializeLostBookieRecoveryDelay(int lostBookieRecoveryDelay) throws
            ReplicationException.UnavailableException {
        log.debug("initializeLostBookieRecoveryDelay()");
        try {
            store.put(lostBookieRecoveryDelayPath, Integer.toString(lostBookieRecoveryDelay).getBytes(UTF_8),
                    Optional.of(-1L)).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
        } catch (ExecutionException ee) {
            if (ee.getCause() instanceof MetadataStoreException.BadVersionException) {
                log.info("lostBookieRecoveryDelay node is already present, so using existing value");
                return false;
            } else {
                log.error().exception(ee).log("Error while initializing LostBookieRecoveryDelay");
                throw new ReplicationException.UnavailableException("Error contacting zookeeper", ee);
            }
        } catch (TimeoutException ex) {
            log.error().exception(ex).log("Error while initializing LostBookieRecoveryDelay");
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ex);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        }
        return true;
    }

    @Override
    public void setLostBookieRecoveryDelay(int lostBookieRecoveryDelay) throws
            ReplicationException.UnavailableException {
        log.debug("setLostBookieRecoveryDelay()");
        try {
            store.put(lostBookieRecoveryDelayPath, Integer.toString(lostBookieRecoveryDelay).getBytes(UTF_8),
                    Optional.empty()).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);

        } catch (ExecutionException | TimeoutException ee) {
            log.error().exception(ee).log("Error while setting LostBookieRecoveryDelay");
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        }
    }

    @Override
    public int getLostBookieRecoveryDelay() throws ReplicationException.UnavailableException {
        log.debug("getLostBookieRecoveryDelay()");
        try {
            byte[] data = store.get(lostBookieRecoveryDelayPath).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS)
                    .get().getValue();
            return Integer.parseInt(new String(data, UTF_8));
        } catch (ExecutionException | TimeoutException ee) {
            log.error().exception(ee).log("Error while getting LostBookieRecoveryDelay");
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        }
    }

    @Override
    public void notifyLostBookieRecoveryDelayChanged(BookkeeperInternalCallbacks.GenericCallback<Void> cb) throws
            ReplicationException.UnavailableException {
        log.debug("notifyLostBookieRecoveryDelayChanged()");
        synchronized (lostBookieRecoveryDelayCallbacks) {
            lostBookieRecoveryDelayCallbacks.add(cb);
        }
        try {
            if (!store.exists(lostBookieRecoveryDelayPath).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS)) {
                cb.operationComplete(0, null);
                return;
            }

        } catch (ExecutionException | TimeoutException ee) {
            log.error().exception(ee).log("Error while checking the state of lostBookieRecoveryDelay");
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        }
    }

    @Override
    public String getReplicationWorkerIdRereplicatingLedger(long ledgerId)
            throws ReplicationException.UnavailableException {

        try {
            Optional<GetResult> optRes = store.get(getUrLedgerLockPath(urLockPath, ledgerId))
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            if (!optRes.isPresent()) {
                // this is ok.
                return null;
            }

            byte[] lockData = optRes.get().getValue();
            LockDataFormat lock = new LockDataFormat();
            lock.parseFromTextFormat(lockData);
            return lock.getBookieId();
        } catch (ExecutionException | TimeoutException e) {
            log.error().exception(e).log("Error while getting ReplicationWorkerId rereplicating Ledger");
            throw new ReplicationException.UnavailableException(
                    "Error while getting ReplicationWorkerId rereplicating Ledger", e);
        } catch (InterruptedException e) {
            log.error().exception(e).log("Got interrupted while getting ReplicationWorkerId rereplicating Ledger");
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", e);
        } catch (RuntimeException e) {
            log.error().exception(e).log("Error while parsing ZK data of lock");
            throw new ReplicationException.UnavailableException("Error while parsing ZK data of lock", e);
        }
    }

    @Override
    public void setCheckAllLedgersCTime(long checkAllLedgersCTime) throws ReplicationException.UnavailableException {
        log.debug("setCheckAllLedgersCTime");
        try {
            CheckAllLedgersFormat builder = new CheckAllLedgersFormat();
            builder.setCheckAllLedgersCTime(checkAllLedgersCTime);
            byte[] checkAllLedgersFormatByteArray = builder.toByteArray();

            store.put(checkAllLedgersCtimePath, checkAllLedgersFormatByteArray, Optional.empty())
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
        } catch (ExecutionException | TimeoutException ee) {
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        }
    }

    @Override
    public long getCheckAllLedgersCTime() throws ReplicationException.UnavailableException {
        log.debug("getCheckAllLedgersCTime");
        try {
            Optional<GetResult> optRes = store.get(checkAllLedgersCtimePath).get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            if (!optRes.isPresent()) {
                log.warn("checkAllLedgersCtimeZnode is not yet available");
                return -1;
            }
            byte[] data = optRes.get().getValue();
            CheckAllLedgersFormat checkAllLedgersFormat = new CheckAllLedgersFormat();
            checkAllLedgersFormat.parseFrom(data);
            return checkAllLedgersFormat.hasCheckAllLedgersCTime() ? checkAllLedgersFormat.getCheckAllLedgersCTime()
                    : -1;
        } catch (ExecutionException | TimeoutException ee) {
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        } catch (RuntimeException ipbe) {
            throw new ReplicationException.UnavailableException("Error while parsing ZK protobuf binary data", ipbe);
        }
    }

    @Override
    public void setPlacementPolicyCheckCTime(long placementPolicyCheckCTime) throws
            ReplicationException.UnavailableException {
        log.debug("setPlacementPolicyCheckCTime");
        try {
            PlacementPolicyCheckFormat builder = new PlacementPolicyCheckFormat();
            builder.setPlacementPolicyCheckCTime(placementPolicyCheckCTime);
            byte[] placementPolicyCheckFormatByteArray = builder.toByteArray();
            store.put(placementPolicyCheckCtimePath, placementPolicyCheckFormatByteArray, Optional.empty())
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
        } catch (ExecutionException | TimeoutException ke) {
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ke);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        }
    }

    @Override
    public long getPlacementPolicyCheckCTime() throws ReplicationException.UnavailableException {
        log.debug("getPlacementPolicyCheckCTime");
        try {
            Optional<GetResult> optRes = store.get(placementPolicyCheckCtimePath)
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            if (!optRes.isPresent()) {
                log.warn("placementPolicyCheckCtimeZnode is not yet available");
                return -1;
            }
            byte[] data = optRes.get().getValue();
            PlacementPolicyCheckFormat placementPolicyCheckFormat = new PlacementPolicyCheckFormat();
            placementPolicyCheckFormat.parseFrom(data);
            return placementPolicyCheckFormat.hasPlacementPolicyCheckCTime()
                    ? placementPolicyCheckFormat.getPlacementPolicyCheckCTime() : -1;
        } catch (ExecutionException | TimeoutException ee) {
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        } catch (RuntimeException ipbe) {
            throw new ReplicationException.UnavailableException("Error while parsing ZK protobuf binary data", ipbe);
        }
    }

    @Override
    public void setReplicasCheckCTime(long replicasCheckCTime) throws ReplicationException.UnavailableException {
        try {
            ReplicasCheckFormat builder = new ReplicasCheckFormat();
            builder.setReplicasCheckCTime(replicasCheckCTime);
            byte[] replicasCheckFormatByteArray = builder.toByteArray();
            store.put(replicasCheckCtimePath, replicasCheckFormatByteArray, Optional.empty())
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            log.debug("setReplicasCheckCTime completed successfully");
        } catch (ExecutionException | TimeoutException ke) {
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ke);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        }
    }

    @Override
    public long getReplicasCheckCTime() throws ReplicationException.UnavailableException {
        try {
            Optional<GetResult> optRes = store.get(replicasCheckCtimePath)
                    .get(BLOCKING_CALL_TIMEOUT, MILLISECONDS);
            if (!optRes.isPresent()) {
                log.warn("placementPolicyCheckCtimeZnode is not yet available");
                return -1;
            }
            byte[] data = optRes.get().getValue();
            ReplicasCheckFormat replicasCheckFormat = new ReplicasCheckFormat();
            replicasCheckFormat.parseFrom(data);
            log.debug("getReplicasCheckCTime completed successfully");
            return replicasCheckFormat.hasReplicasCheckCTime() ? replicasCheckFormat.getReplicasCheckCTime() : -1;
        } catch (ExecutionException | TimeoutException ee) {
            throw new ReplicationException.UnavailableException("Error contacting zookeeper", ee);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new ReplicationException.UnavailableException("Interrupted while contacting zookeeper", ie);
        } catch (RuntimeException ipbe) {
            throw new ReplicationException.UnavailableException("Error while parsing ZK protobuf binary data", ipbe);
        }
    }

    @SuppressWarnings("deprecation")
    @Override
    public void notifyUnderReplicationLedgerChanged(BookkeeperInternalCallbacks.GenericCallback<Void> cb)
            throws ReplicationException.UnavailableException {
        //The store listener callback executor is metadata-store executor,
        //in cb.operationComplete(0, null), it will get all underreplication ledgers from metadata-store, it's sync
        //operation. So it's a deadlock.
//        store.registerListener(e -> {
//            if (e.getType() == NotificationType.Deleted && ID_EXTRACTION_PATTERN.matcher(e.getPath()).find()) {
//                cb.operationComplete(0, null);
//            }
//        });
    }
}
