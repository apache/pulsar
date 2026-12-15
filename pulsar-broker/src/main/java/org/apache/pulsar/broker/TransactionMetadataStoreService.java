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
package org.apache.pulsar.broker;

import static org.apache.pulsar.transaction.coordinator.impl.MLTransactionLogImpl.getMLTransactionLogName;
import static org.apache.pulsar.transaction.coordinator.proto.TxnStatus.ABORTING;
import static org.apache.pulsar.transaction.coordinator.proto.TxnStatus.COMMITTING;
import com.google.common.annotations.VisibleForTesting;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.pulsar.broker.namespace.NamespaceBundleOwnershipListener;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.transaction.exception.coordinator.TransactionCoordinatorException;
import org.apache.pulsar.broker.transaction.recover.TransactionRecoverTrackerImpl;
import org.apache.pulsar.broker.transaction.timeout.TransactionTimeoutTrackerFactoryImpl;
import org.apache.pulsar.client.api.PulsarClientException.BrokerPersistenceException;
import org.apache.pulsar.client.api.PulsarClientException.ConnectException;
import org.apache.pulsar.client.api.PulsarClientException.LookupException;
import org.apache.pulsar.client.api.transaction.TransactionBufferClient;
import org.apache.pulsar.client.api.transaction.TransactionBufferClientException.ReachMaxPendingOpsException;
import org.apache.pulsar.client.api.transaction.TransactionBufferClientException.RequestTimeoutException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.LookupTopicResult;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStore;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStoreProvider;
import org.apache.pulsar.transaction.coordinator.TransactionRecoverTracker;
import org.apache.pulsar.transaction.coordinator.TransactionSubscription;
import org.apache.pulsar.transaction.coordinator.TransactionTimeoutTracker;
import org.apache.pulsar.transaction.coordinator.TransactionTimeoutTrackerFactory;
import org.apache.pulsar.transaction.coordinator.TxnMeta;
import org.apache.pulsar.transaction.coordinator.exceptions.CoordinatorException.CoordinatorNotFoundException;
import org.apache.pulsar.transaction.coordinator.exceptions.CoordinatorException.InvalidTxnStatusException;
import org.apache.pulsar.transaction.coordinator.exceptions.CoordinatorException.TransactionMetadataStoreStateException;
import org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriterConfig;
import org.apache.pulsar.transaction.coordinator.proto.TxnStatus;

@CustomLog
public class TransactionMetadataStoreService {
    private final Map<TransactionCoordinatorID, TransactionMetadataStore> stores;
    private final TransactionMetadataStoreProvider transactionMetadataStoreProvider;
    private final PulsarService pulsarService;
    private final TransactionBufferClient tbClient;
    private final TransactionTimeoutTrackerFactory timeoutTrackerFactory;
    private static final long endTransactionRetryIntervalTime = 1000;
    private final Timer transactionOpRetryTimer;
    // this semaphore for loading one transaction coordinator with the same tc id on the same time
    private final ConcurrentLongHashMap<Semaphore> tcLoadSemaphores;
    // one connect request opens the transactionMetaStore the other request will add to the queue, when the open op
    // finishes the request will be polled and will complete the future
    private final ConcurrentLongHashMap<ConcurrentLinkedDeque<CompletableFuture<Void>>> pendingConnectRequests;
    // serializes the load and unload operations of the same transaction coordinator
    private final Map<TransactionCoordinatorID, CompletableFuture<Void>> tcOperationBarriers;
    // the current load round of each coordinator, so an unload can invalidate an open that has not started yet
    private final Map<TransactionCoordinatorID, CoordinatorLoadRound> coordinatorLoadRounds;
    private final ExecutorService internalPinnedExecutor;
    @VisibleForTesting
    private volatile Function<TransactionCoordinatorID, CompletableFuture<Void>> loadBeforeOpenHook;
    @VisibleForTesting
    private volatile Consumer<TransactionCoordinatorID> loadOpeningHook;
    @VisibleForTesting
    private volatile Supplier<CompletableFuture<PartitionedTopicMetadata>> coordinatorMetadataLoader;
    @VisibleForTesting
    private volatile Supplier<CompletableFuture<PartitionedTopicMetadata>> bundleCoordinatorMetadataLoader;

    private static final long COORDINATOR_RECOVERY_RETRY_DELAY_MS = 2000L;

    public TransactionMetadataStoreService(TransactionMetadataStoreProvider transactionMetadataStoreProvider,
                                           PulsarService pulsarService, TransactionBufferClient tbClient,
                                           HashedWheelTimer timer) {
        this.pulsarService = pulsarService;
        this.stores = new ConcurrentHashMap<>();
        this.transactionMetadataStoreProvider = transactionMetadataStoreProvider;
        this.tbClient = tbClient;
        this.timeoutTrackerFactory = new TransactionTimeoutTrackerFactoryImpl(this, timer);
        this.transactionOpRetryTimer = timer;
        this.tcLoadSemaphores = ConcurrentLongHashMap.<Semaphore>newBuilder().build();
        this.pendingConnectRequests =
                ConcurrentLongHashMap.<ConcurrentLinkedDeque<CompletableFuture<Void>>>newBuilder().build();
        this.tcOperationBarriers = new ConcurrentHashMap<>();
        this.coordinatorLoadRounds = new ConcurrentHashMap<>();
        ThreadFactory threadFactory =
                new ExecutorProvider.ExtendedThreadFactory("transaction-coordinator-thread-factory");
        this.internalPinnedExecutor = Executors.newSingleThreadScheduledExecutor(threadFactory);
    }

    @VisibleForTesting
    public void setLoadBeforeOpenHook(Function<TransactionCoordinatorID, CompletableFuture<Void>> hook) {
        this.loadBeforeOpenHook = hook;
    }

    @VisibleForTesting
    public void setLoadOpeningHook(Consumer<TransactionCoordinatorID> hook) {
        this.loadOpeningHook = hook;
    }

    @VisibleForTesting
    public void setCoordinatorMetadataLoader(
            Supplier<CompletableFuture<PartitionedTopicMetadata>> metadataLoader) {
        this.coordinatorMetadataLoader = metadataLoader;
    }

    @VisibleForTesting
    public void setBundleCoordinatorMetadataLoader(
            Supplier<CompletableFuture<PartitionedTopicMetadata>> metadataLoader) {
        this.bundleCoordinatorMetadataLoader = metadataLoader;
    }

    /**
     * Recovers the transaction coordinators assigned to this broker once the broker is ready.
     * <p>
     * A coordinator is otherwise opened only by {@link #handleTcClientConnect(TransactionCoordinatorID)}, so after
     * a broker restart no coordinator is loaded until a transaction client connects. The transaction buffer of a
     * partition recovers the open transactions of its coordinator from the partition's own ledger and holds back
     * every message after the first entry of an open transaction. If the client that opened the transaction
     * crashed, those partitions deliver nothing until the coordinator times the transaction out, and that cannot
     * happen while the coordinator is not loaded. Looking the coordinator assignments up at startup therefore
     * restores both the coordinators and their timeout trackers without waiting for a client.
     */
    public void start() {
        pulsarService.getNamespaceService().addNamespaceBundleOwnershipListener(
                new NamespaceBundleOwnershipListener() {
                    @Override
                    public void onLoad(NamespaceBundle bundle) {
                        recoverTransactionCoordinatorsInBundle(bundle);
                    }

                    @Override
                    public void unLoad(NamespaceBundle bundle) {
                        removeTransactionCoordinatorsInBundle(bundle);
                    }

                    @Override
                    public boolean test(NamespaceBundle bundle) {
                        return NamespaceName.SYSTEM_NAMESPACE.equals(bundle.getNamespaceObject());
                    }
                });
        pulsarService.runWhenReadyForIncomingRequests(this::recoverAssignedTransactionCoordinators);
    }

    private void recoverTransactionCoordinatorsInBundle(NamespaceBundle bundle) {
        recoverTransactionCoordinatorsInBundle(bundle, 0);
    }

    private void recoverTransactionCoordinatorsInBundle(NamespaceBundle bundle, int attempt) {
        fetchCoordinatorMetadata(true)
                .thenAccept(metadata -> {
                    log.debug().attr("bundle", bundle).attr("partitions", metadata.partitions)
                            .log("Recovering transaction coordinators in namespace bundle");
                    forEachCoordinator(metadata, bundle, tcId -> recoverTransactionCoordinator(tcId, 0));
                })
                .exceptionallyCompose(ex -> {
                    if (!pulsarService.isRunning()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    if (attempt == 0) {
                        log.warn().attr("bundle", bundle).exception(ex)
                                .log("Failed to list transaction coordinators in namespace bundle, retrying");
                    } else {
                        log.debug().attr("bundle", bundle).attr("attempt", attempt).exception(ex)
                                .log("Failed to list transaction coordinators in namespace bundle, retrying");
                    }
                    // Retry while this broker still serves the bundle that triggered the recovery. If ownership
                    // cannot be checked because the metadata store is failing, keep retrying (fail-open): each
                    // coordinator recovery re-checks ownership before loading a store.
                    return pulsarService.getNamespaceService().isNamespaceBundleOwned(bundle)
                            .handle((owned, ownershipError) -> {
                                if (ownershipError != null) {
                                    log.debug().attr("bundle", bundle).exception(ownershipError)
                                            .log("Failed to check transaction coordinator ownership, retrying");
                                    return true;
                                }
                                return owned;
                            })
                            .thenCompose(owned -> {
                                if (!owned) {
                                    log.debug().attr("bundle", bundle)
                                            .log("Stop retrying transaction coordinator listing after ownership loss");
                                    return CompletableFuture.completedFuture(null);
                                }
                                scheduleCoordinatorEnumerationRetry(
                                        () -> recoverTransactionCoordinatorsInBundle(bundle, attempt + 1));
                                return CompletableFuture.completedFuture(null);
                            });
                });
    }

    private void removeTransactionCoordinatorsInBundle(NamespaceBundle bundle) {
        forEachCoordinatorInBundle(bundle, tcId -> {
            final TopicName assignTopic =
                    SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId());
            // The bundle may have been acquired again after this unload event was emitted. Only remove the store
            // when this broker no longer serves the coordinator's assignment.
            pulsarService.getNamespaceService().isServiceUnitOwnedAsync(assignTopic)
                    .thenAccept(owned -> {
                        if (!owned) {
                            removeTransactionMetadataStore(tcId);
                        }
                    })
                    .exceptionally(ex -> {
                        log.debug().attr("tcId", tcId).exception(ex)
                                .log("Failed to check transaction coordinator ownership before removal");
                        removeTransactionMetadataStore(tcId);
                        return null;
                    });
        });
    }

    private void forEachCoordinatorInBundle(NamespaceBundle bundle,
                                            Consumer<TransactionCoordinatorID> consumer) {
        fetchCoordinatorMetadata(false)
                .thenAccept(metadata -> forEachCoordinator(metadata, bundle, consumer))
                .exceptionally(ex -> {
                    log.warn().attr("bundle", bundle).exception(ex)
                            .log("Failed to resolve transaction coordinators in namespace bundle");
                    return null;
                });
    }

    private void forEachCoordinator(PartitionedTopicMetadata metadata, NamespaceBundle bundle,
                                    Consumer<TransactionCoordinatorID> consumer) {
        for (int i = 0; i < metadata.partitions; i++) {
            if (bundle.includes(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition(i))) {
                consumer.accept(TransactionCoordinatorID.get(i));
            }
        }
    }

    @VisibleForTesting
    public void recoverAssignedTransactionCoordinators() {
        recoverAssignedTransactionCoordinators(0);
    }

    private void recoverAssignedTransactionCoordinators(int attempt) {
        if (!pulsarService.isRunning()) {
            return;
        }
        fetchCoordinatorMetadata(false)
                .thenAccept(metadata -> {
                    log.debug().attr("partitions", metadata.partitions).attr("attempt", attempt)
                            .log("Recovering transaction coordinators from startup scan");
                    for (int i = 0; i < metadata.partitions; i++) {
                        recoverTransactionCoordinator(TransactionCoordinatorID.get(i), 0);
                    }
                })
                .exceptionallyCompose(ex -> {
                    if (!pulsarService.isRunning()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    if (attempt == 0) {
                        log.warn().exception(ex).log("Failed to list transaction coordinators, retrying");
                    } else {
                        log.debug().attr("attempt", attempt).exception(ex)
                                .log("Failed to list transaction coordinators, retrying");
                    }
                    // Keep retrying while the broker is running: an already ready broker does not receive another
                    // startup event, and loading a coordinator that is already present is idempotent.
                    scheduleCoordinatorEnumerationRetry(
                            () -> recoverAssignedTransactionCoordinators(attempt + 1));
                    return CompletableFuture.completedFuture(null);
                });
    }

    private CompletableFuture<PartitionedTopicMetadata> fetchCoordinatorMetadata(boolean bundleOwnership) {
        Supplier<CompletableFuture<PartitionedTopicMetadata>> loader =
                bundleOwnership ? bundleCoordinatorMetadataLoader : coordinatorMetadataLoader;
        if (loader != null) {
            try {
                return loader.get();
            } catch (Throwable t) {
                return FutureUtil.failedFuture(t);
            }
        }
        return pulsarService.getBrokerService()
                .fetchPartitionedTopicMetadataAsync(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN);
    }

    private CompletableFuture<Void> invokeLoadBeforeOpenHook(TransactionCoordinatorID tcId) {
        Function<TransactionCoordinatorID, CompletableFuture<Void>> hook = loadBeforeOpenHook;
        if (hook == null) {
            return CompletableFuture.completedFuture(null);
        }
        try {
            CompletableFuture<Void> future = hook.apply(tcId);
            return future != null ? future : CompletableFuture.completedFuture(null);
        } catch (Throwable t) {
            return FutureUtil.failedFuture(t);
        }
    }

    private void invokeLoadOpeningHook(TransactionCoordinatorID tcId) {
        Consumer<TransactionCoordinatorID> hook = loadOpeningHook;
        if (hook != null) {
            hook.accept(tcId);
        }
    }

    private void scheduleCoordinatorEnumerationRetry(Runnable task) {
        try {
            pulsarService.getExecutor().schedule(task,
                    COORDINATOR_RECOVERY_RETRY_DELAY_MS, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            log.debug().log("Transaction coordinator enumeration retry task rejected");
        }
    }

    /**
     * If the coordinator has a transaction log, looks up the coordinator assignment and, when this broker owns it,
     * loads the coordinator's store.
     *
     * @param tcId the coordinator to recover
     * @param attempt the zero-based recovery attempt
     */
    private void recoverTransactionCoordinator(TransactionCoordinatorID tcId, int attempt) {
        if (!pulsarService.isRunning()) {
            return;
        }
        final TopicName assignTopic =
                SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId());
        // A coordinator without a transaction log has no transaction to recover. Check this before the lookup so
        // startup recovery does not send a lookup for every unused coordinator while the load manager is still
        // initializing.
        transactionLogExists(tcId)
                .thenCompose(exists -> {
                    if (!exists) {
                        log.debug().attr("tcId", tcId).log("Skipping coordinator recovery without a transaction log");
                        return CompletableFuture.completedFuture(null);
                    }
                    log.debug().attr("tcId", tcId).log("Recovering coordinator with an existing transaction log");
                    return lookupTransactionCoordinator(assignTopic)
                            .thenCompose(__ -> pulsarService.getNamespaceService()
                                    .isServiceUnitOwnedAsync(assignTopic))
                            .thenCompose(owned -> {
                                if (!owned) {
                                    log.debug().attr("tcId", tcId).attr("attempt", attempt)
                                            .log("Coordinator assignment is not owned by this broker");
                                    // The lookup may have made another broker the owner. Check again after the
                                    // assignment has settled so that a concurrent lookup cannot leave the
                                    // coordinator without a store.
                                    if (attempt == 0) {
                                        scheduleTransactionCoordinatorRecovery(tcId, attempt + 1);
                                    }
                                    return CompletableFuture.completedFuture(null);
                                }
                                return handleTcClientConnect(tcId).thenRun(() ->
                                        log.debug().attr("tcId", tcId).log("Recovered transaction coordinator"));
                            });
                })
                .exceptionallyCompose(ex -> {
                    if (!pulsarService.isRunning()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    log.debug().attr("tcId", tcId).attr("attempt", attempt).exception(ex)
                            .log("Failed to recover transaction coordinator, retrying");
                    scheduleTransactionCoordinatorRecovery(tcId, attempt + 1);
                    return CompletableFuture.completedFuture(null);
                });
    }

    private void scheduleTransactionCoordinatorRecovery(TransactionCoordinatorID tcId, int attempt) {
        try {
            pulsarService.getExecutor().schedule(() -> recoverTransactionCoordinator(tcId, attempt),
                    COORDINATOR_RECOVERY_RETRY_DELAY_MS, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            log.debug().attr("tcId", tcId).log("Transaction coordinator recovery task rejected");
        }
    }

    private CompletableFuture<LookupTopicResult> lookupTransactionCoordinator(TopicName assignTopic) {
        try {
            if (pulsarService.getClient() instanceof PulsarClientImpl client) {
                return client.getLookup().getBroker(assignTopic);
            }
            return FutureUtil.failedFuture(new IllegalStateException(
                    "Transaction coordinator lookup requires a PulsarClientImpl"));
        } catch (Throwable t) {
            return FutureUtil.failedFuture(t);
        }
    }

    private CompletableFuture<Boolean> transactionLogExists(TransactionCoordinatorID tcId) {
        return pulsarService.getPulsarResources().getTopicResources()
                .persistentTopicExists(getMLTransactionLogName(tcId));
    }

    public CompletableFuture<Void> handleTcClientConnect(TransactionCoordinatorID tcId) {
        return loadTransactionMetadataStore(tcId);
    }

    private CompletableFuture<Void> loadTransactionMetadataStore(TransactionCoordinatorID tcId) {
        final CoordinatorLoadRound round =
                coordinatorLoadRounds.computeIfAbsent(tcId, id -> new CoordinatorLoadRound());
        return serialize(tcId, () -> checkTransactionCoordinatorOwnership(tcId)
                .thenCompose(__ -> {
                    if (round.isCancelled()) {
                        return FutureUtil.failedFuture(coordinatorUnloadingException(tcId));
                    }
                    return doLoadTransactionMetadataStore(tcId, round);
                }));
    }

    private static ServiceUnitNotReadyException coordinatorUnloadingException(TransactionCoordinatorID tcId) {
        return new ServiceUnitNotReadyException("Transaction coordinator " + tcId + " is being unloaded");
    }

    private CompletableFuture<Void> checkTransactionCoordinatorOwnership(TransactionCoordinatorID tcId) {
        return pulsarService.getBrokerService().checkTopicNsOwnership(SystemTopicNames
                .TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId()).toString());
    }

    private CompletableFuture<Void> doLoadTransactionMetadataStore(TransactionCoordinatorID tcId,
                                                                   CoordinatorLoadRound round) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (stores.get(tcId) != null) {
                completableFuture.complete(null);
                return;
            }
            if (round.isCancelled()) {
                completableFuture.completeExceptionally(coordinatorUnloadingException(tcId));
                return;
            }
            final Semaphore tcLoadSemaphore = this.tcLoadSemaphores
                    .computeIfAbsent(tcId.getId(), (id) -> new Semaphore(1));
            Deque<CompletableFuture<Void>> deque = pendingConnectRequests
                    .computeIfAbsent(tcId.getId(), (id) -> new ConcurrentLinkedDeque<>());
            if (tcLoadSemaphore.tryAcquire()) {
                // when tcLoadSemaphore.release(), this command will acquire semaphore,
                // so we should jude the store exist again.
                if (stores.get(tcId) != null) {
                    tcLoadSemaphore.release();
                    completableFuture.complete(null);
                    return;
                }

                TransactionTimeoutTracker timeoutTracker = timeoutTrackerFactory.newTracker(tcId);
                TransactionRecoverTracker recoverTracker =
                        new TransactionRecoverTrackerImpl(TransactionMetadataStoreService.this,
                                timeoutTracker, tcId.getId(), round::isCancelled);
                CompletableFuture<TransactionMetadataStore> openFuture;
                synchronized (round) {
                    if (round.isCancelled()) {
                        tcLoadSemaphore.release();
                        completableFuture.completeExceptionally(coordinatorUnloadingException(tcId));
                        return;
                    }
                    openFuture = openTransactionMetadataStore(tcId, timeoutTracker, recoverTracker, round);
                }
                openFuture.thenAccept(store -> internalPinnedExecutor.execute(() -> {
                    if (round.isCancelled()) {
                        // The bundle moved while this open was already in progress. Close the store before the
                        // unload is allowed to release ownership; do not publish it on this broker.
                        store.closeAsync().whenComplete((v, ex) -> {
                            if (ex != null) {
                                log.error().attr("tcId", tcId).exception(ex)
                                        .log("Close transaction meta store opened during unload");
                            }
                            ServiceUnitNotReadyException cause = coordinatorUnloadingException(tcId);
                            tcLoadSemaphore.release();
                            completableFuture.completeExceptionally(cause);
                            failPendingLoads(deque, cause);
                        });
                        return;
                    }
                    // TransactionMetadataStore initialization
                    // need to use TransactionMetadataStore itself.
                    // we need to put store into stores map before
                    // handle committing and aborting transaction.
                    stores.put(tcId, store);
                    log.info().attr("tcId", tcId).log("Added new transaction meta store");
                    recoverTracker.handleCommittingAndAbortingTransaction();
                    timeoutTracker.start();
                    tcLoadSemaphore.release();
                    completableFuture.complete(null);
                    completePendingLoads(deque);
                })).exceptionally(e -> {
                    internalPinnedExecutor.execute(() -> {
                        Throwable realCause = FutureUtil.unwrapCompletionException(e);
                        tcLoadSemaphore.release();
                        completableFuture.completeExceptionally(realCause);
                        failPendingLoads(deque, realCause);
                        if (round.isCancelled() || realCause instanceof ServiceUnitNotReadyException) {
                            log.debug().attr("tcId", tcId.getId()).exception(e)
                                    .log("Transaction coordinator load did not complete");
                        } else {
                            log.error().attr("tcId", tcId.getId()).exception(e)
                                    .log("Add transaction metadata store error");
                        }
                    });
                    return null;
                });
            } else {
                // only one command can open transaction metadata store,
                // other will be added to the deque, when the op of openTransactionMetadataStore finished
                // then handle the requests witch in the queue
                deque.add(completableFuture);
                log.debug()
                        .attr("tcId", tcId)
                        .log("Handle tc client connect added into pending queue");
            }
        });
        return completableFuture;
    }

    private static void completePendingLoads(Deque<CompletableFuture<Void>> deque) {
        CompletableFuture<Void> future;
        while ((future = deque.poll()) != null) {
            future.complete(null);
        }
    }

    private static void failPendingLoads(Deque<CompletableFuture<Void>> deque, Throwable cause) {
        CompletableFuture<Void> future;
        while ((future = deque.poll()) != null) {
            future.completeExceptionally(cause);
        }
    }

    /**
     * Serializes the load and unload operations of the same transaction coordinator. The next operation starts
     * after the previous one has completed, so a coordinator that is being unloaded cannot be re-opened by an
     * in-flight recovery, and an unload cannot run while its store is still being recovered.
     */
    private CompletableFuture<Void> serialize(TransactionCoordinatorID tcId,
                                              Supplier<CompletableFuture<Void>> operation) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> operationDone = new CompletableFuture<>();
        AtomicReference<CompletableFuture<Void>> precedingOperation = new AtomicReference<>();
        tcOperationBarriers.compute(tcId, (id, previous) -> {
            precedingOperation.set(previous != null ? previous : CompletableFuture.completedFuture(null));
            return operationDone;
        });
        precedingOperation.get().handle((r, e) -> null)
                .thenCompose(ignore -> operation.get())
                .whenComplete((r, e) -> {
                    if (e != null) {
                        result.completeExceptionally(e);
                    } else {
                        result.complete(r);
                    }
                    // Release the barrier on the broker executor: the next operation runs as a dependent of
                    // operationDone and could otherwise run nested in this stack frame.
                    try {
                        operationDone.completeAsync(() -> null, pulsarService.getExecutor());
                    } catch (RejectedExecutionException ree) {
                        operationDone.complete(null);
                    }
                });
        operationDone.whenComplete((r, e) -> tcOperationBarriers.remove(tcId, operationDone));
        return result;
    }

    public CompletableFuture<TransactionMetadataStore>
    openTransactionMetadataStore(TransactionCoordinatorID tcId,
                                 TransactionTimeoutTracker timeoutTracker,
                                 TransactionRecoverTracker recoverTracker) {
        return openTransactionMetadataStore(tcId, timeoutTracker, recoverTracker, null);
    }

    private CompletableFuture<TransactionMetadataStore>
    openTransactionMetadataStore(TransactionCoordinatorID tcId,
                                 TransactionTimeoutTracker timeoutTracker,
                                 TransactionRecoverTracker recoverTracker,
                                 CoordinatorLoadRound round) {
        final Timer brokerClientSharedTimer = pulsarService.getBrokerClientSharedTimer();
        final ServiceConfiguration serviceConfiguration = pulsarService.getConfiguration();
        final TxnLogBufferedWriterConfig txnLogBufferedWriterConfig = new TxnLogBufferedWriterConfig();
        txnLogBufferedWriterConfig.setBatchEnabled(serviceConfiguration.isTransactionLogBatchedWriteEnabled());
        txnLogBufferedWriterConfig
                .setBatchedWriteMaxRecords(serviceConfiguration.getTransactionLogBatchedWriteMaxRecords());
        txnLogBufferedWriterConfig.setBatchedWriteMaxSize(serviceConfiguration.getTransactionLogBatchedWriteMaxSize());
        txnLogBufferedWriterConfig
                .setBatchedWriteMaxDelayInMillis(serviceConfiguration.getTransactionLogBatchedWriteMaxDelayInMillis());

        return pulsarService.getBrokerService().getManagedLedgerConfig(getMLTransactionLogName(tcId))
                .thenCompose(v -> invokeLoadBeforeOpenHook(tcId).thenCompose(__ -> {
                    Supplier<CompletableFuture<TransactionMetadataStore>> openStore = () ->
                            transactionMetadataStoreProvider.openStore(tcId,
                                    pulsarService.getManagedLedgerStorage()
                                            .getManagedLedgerStorageClass(v.getStorageClassName())
                                            .get().getManagedLedgerFactory(), v,
                                    timeoutTracker, recoverTracker,
                                    pulsarService.getConfig().getMaxActiveTransactionsPerCoordinator(),
                                    txnLogBufferedWriterConfig, brokerClientSharedTimer);
                    if (round == null) {
                        invokeLoadOpeningHook(tcId);
                        return openStore.get();
                    }
                    // The cancellation check and the start of the ledger open are covered by the same lock, so
                    // an unload either invalidates the open before it starts or waits for it to finish.
                    synchronized (round) {
                        if (round.isCancelled()) {
                            return FutureUtil.failedFuture(coordinatorUnloadingException(tcId));
                        }
                        invokeLoadOpeningHook(tcId);
                        return openStore.get();
                    }
                }));
    }

    public CompletableFuture<Void> removeTransactionMetadataStore(TransactionCoordinatorID tcId) {
        return serialize(tcId, () -> doRemoveTransactionMetadataStore(tcId));
    }

    /**
     * Cancels the in-flight recovery of the coordinators assigned to the bundle and removes their stores. The
     * returned future completes only after every started open has finished and closed its store, so the caller can
     * wait for it before releasing the bundle ownership.
     */
    public CompletableFuture<Void> unloadTransactionMetadataStores(NamespaceBundle bundle) {
        Set<TransactionCoordinatorID> coordinators = new HashSet<>(stores.keySet());
        coordinators.addAll(coordinatorLoadRounds.keySet());
        List<CompletableFuture<Void>> removals = new ArrayList<>();
        for (TransactionCoordinatorID tcId : coordinators) {
            if (!bundle.includes(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN
                    .getPartition((int) tcId.getId()))) {
                continue;
            }
            CoordinatorLoadRound round = coordinatorLoadRounds.remove(tcId);
            if (round != null) {
                round.cancel();
            }
            removals.add(removeTransactionMetadataStore(tcId));
        }
        return FutureUtil.waitForAll(removals);
    }

    private CompletableFuture<Void> doRemoveTransactionMetadataStore(TransactionCoordinatorID tcId) {
        TransactionMetadataStore metadataStore = stores.remove(tcId);
        if (metadataStore == null) {
            return CompletableFuture.completedFuture(null);
        }
        return metadataStore.closeAsync().handle((v, ex) -> {
            if (ex != null) {
                log.error().attr("tcId", tcId).exception(ex).log("Close transaction metadata store");
            } else {
                log.info().attr("tcId", tcId).log("Removed and closed transaction meta store");
            }
            return null;
        });
    }

    public CompletableFuture<TxnID> newTransaction(TransactionCoordinatorID tcId, long timeoutInMills,
                                                   String owner) {
        TransactionMetadataStore store = stores.get(tcId);
        if (store == null) {
            return FutureUtil.failedFuture(new CoordinatorNotFoundException(tcId));
        }
        return store.newTransaction(timeoutInMills, owner);
    }

    public CompletableFuture<Void> addProducedPartitionToTxn(TxnID txnId, List<String> partitions) {
        TransactionCoordinatorID tcId = getTcIdFromTxnId(txnId);
        TransactionMetadataStore store = stores.get(tcId);
        if (store == null) {
            return FutureUtil.failedFuture(new CoordinatorNotFoundException(tcId));
        }
        return store.addProducedPartitionToTxn(txnId, partitions);
    }

    public CompletableFuture<Void> addAckedPartitionToTxn(TxnID txnId, List<TransactionSubscription> partitions) {
        TransactionCoordinatorID tcId = getTcIdFromTxnId(txnId);
        TransactionMetadataStore store = stores.get(tcId);
        if (store == null) {
            return FutureUtil.failedFuture(new CoordinatorNotFoundException(tcId));
        }
        return store.addAckedPartitionToTxn(txnId, partitions);
    }

    public CompletableFuture<TxnMeta> getTxnMeta(TxnID txnId) {
        TransactionCoordinatorID tcId = getTcIdFromTxnId(txnId);
        TransactionMetadataStore store = stores.get(tcId);
        if (store == null) {
            return FutureUtil.failedFuture(new CoordinatorNotFoundException(tcId));
        }
        return store.getTxnMeta(txnId);
    }

    public long getLowWaterMark(TxnID txnID) {
        TransactionCoordinatorID tcId = getTcIdFromTxnId(txnID);
        TransactionMetadataStore store = stores.get(tcId);

        if (store == null) {
            return 0;
        }
        return store.getLowWaterMark();
    }

    public CompletableFuture<Void> updateTxnStatus(TxnID txnId, TxnStatus newStatus, TxnStatus expectedStatus,
                                                   boolean isTimeout) {
        TransactionCoordinatorID tcId = getTcIdFromTxnId(txnId);
        TransactionMetadataStore store = stores.get(tcId);
        if (store == null) {
            return FutureUtil.failedFuture(new CoordinatorNotFoundException(tcId));
        }
        return store.updateTxnStatus(txnId, newStatus, expectedStatus, isTimeout);
    }

    public CompletableFuture<Void> endTransaction(TxnID txnID, int txnAction, boolean isTimeout) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        endTransaction(txnID, txnAction, isTimeout, future);
        return future;
    }

    public void endTransaction(TxnID txnID, int txnAction, boolean isTimeout,
                                                  CompletableFuture<Void> future) {
        TxnStatus newStatus;
        switch (txnAction) {
            case TxnAction.COMMIT_VALUE:
                newStatus = COMMITTING;
                break;
            case TxnAction.ABORT_VALUE:
                newStatus = ABORTING;
                break;
            default:
                TransactionCoordinatorException.UnsupportedTxnActionException exception =
                        new TransactionCoordinatorException.UnsupportedTxnActionException(txnID, txnAction);
                log.error(exception.getMessage());
                future.completeExceptionally(exception);
                return;
        }
        getTxnMeta(txnID)
                .thenCompose(txnMeta -> {
                    if (txnMeta.status() == TxnStatus.OPEN) {
                        return updateTxnStatus(txnID, newStatus, TxnStatus.OPEN, isTimeout)
                                .thenCompose(__ -> endTxnInTransactionBuffer(txnID, txnAction));
                    }
                    return fakeAsyncCheckTxnStatus(txnMeta.status(), txnAction, txnID, newStatus)
                            .thenCompose(__ -> endTxnInTransactionBuffer(txnID, txnAction));
                }).whenComplete((__, ex)-> {
                    if (ex == null) {
                        future.complete(null);
                        return;
                    }
                    if (!isRetryableException(ex)) {
                        log.error()
                                .attr("txnId", txnID)
                                .attr("txnAction", txnAction)
                                .exception(ex)
                                .log("End transaction fail! TxnId: , TxnAction");
                        future.completeExceptionally(ex);
                        return;
                    }
                        log.debug()
                                .attr("txnId", txnID)
                                .attr("txnAction", txnAction)
                                .exception(ex)
                                .log("EndTxnInTransactionBuffer retry! TxnId: , TxnAction");
                                        transactionOpRetryTimer.newTimeout(timeout ->
                                    endTransaction(txnID, txnAction, isTimeout, future),
                            endTransactionRetryIntervalTime, TimeUnit.MILLISECONDS);
                });
    }

    private CompletionStage<Void> fakeAsyncCheckTxnStatus(TxnStatus txnStatus, int txnAction,
                                                          TxnID txnID, TxnStatus expectStatus) {
        boolean isLegal = switch (txnStatus) {
            case COMMITTING -> (txnAction == TxnAction.COMMIT.getValue());
            case ABORTING -> (txnAction == TxnAction.ABORT.getValue());
            default -> false;
        };
        if (!isLegal) {
                log.debug()
                        .attr("txnId", txnID)
                        .attr("txnAction", txnAction)
                        .log("EndTxnInTransactionBuffer op retry! TxnId : , TxnAction");
                        return FutureUtil.failedFuture(
                    new InvalidTxnStatusException(txnID, expectStatus, txnStatus));
        }
       return CompletableFuture.completedFuture(null);
    }

    // when managedLedger fence will remove this tc and reload
    public void handleOpFail(Throwable e, TransactionCoordinatorID tcId) {
        if (e instanceof ManagedLedgerException.ManagedLedgerFencedException) {
            removeTransactionMetadataStore(tcId);
        }
    }

    public void endTransactionForTimeout(TxnID txnID) {
        getTxnMeta(txnID).thenCompose(txnMeta -> {
            if (txnMeta.status() == TxnStatus.OPEN) {
                return endTransaction(txnID, TxnAction.ABORT_VALUE, true);
            } else {
                return null;
            }
        }).exceptionally(e -> {
            if (isRetryableException(e)) {
                endTransaction(txnID, TxnAction.ABORT_VALUE, true);
            } else {
                    log.debug()
                            .attr("txnId", txnID)
                            .log("Transaction have been handle complete, don't need to handle by transaction"
                                    + " timeout! TxnId");
                            }
            return null;
        });
    }

    private CompletableFuture<Void> endTxnInTransactionBuffer(TxnID txnID, int txnAction) {
        return getTxnMeta(txnID)
                .thenCompose(txnMeta -> {
                    long lowWaterMark = getLowWaterMark(txnID);
                    Stream<CompletableFuture<?>> onSubFutureStream = txnMeta.ackedPartitions().stream().map(tbSub -> {
                        switch (txnAction) {
                            case TxnAction.COMMIT_VALUE:
                                return tbClient.commitTxnOnSubscription(
                                        tbSub.getTopic(), tbSub.getSubscription(), txnID.getMostSigBits(),
                                        txnID.getLeastSigBits(), lowWaterMark);
                            case TxnAction.ABORT_VALUE:
                                return tbClient.abortTxnOnSubscription(
                                        tbSub.getTopic(), tbSub.getSubscription(), txnID.getMostSigBits(),
                                        txnID.getLeastSigBits(), lowWaterMark);
                            default:
                                return FutureUtil.failedFuture(
                                        new IllegalStateException("Unsupported txnAction " + txnAction));
                        }
                    });
                    Stream<CompletableFuture<?>> onTopicFutureStream =
                            txnMeta.producedPartitions().stream().map(partition -> {
                                switch (txnAction) {
                                    case TxnAction.COMMIT_VALUE:
                                        return tbClient.commitTxnOnTopic(partition, txnID.getMostSigBits(),
                                                txnID.getLeastSigBits(), lowWaterMark);
                                    case TxnAction.ABORT_VALUE:
                                        return tbClient.abortTxnOnTopic(partition, txnID.getMostSigBits(),
                                            txnID.getLeastSigBits(), lowWaterMark);
                                    default:
                                        return FutureUtil.failedFuture(
                                                new IllegalStateException("Unsupported txnAction " + txnAction));
                        }
                    });
                    return FutureUtil.waitForAll(Stream.concat(onSubFutureStream, onTopicFutureStream)
                                    .collect(Collectors.toList()))
                            .thenCompose(__ -> endTxnInTransactionMetadataStore(txnID, txnAction));
                });
    }

    private static boolean isRetryableException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return (realCause instanceof TransactionMetadataStoreStateException
                || realCause instanceof RequestTimeoutException
                || realCause instanceof ManagedLedgerException
                || realCause instanceof BrokerPersistenceException
                || realCause instanceof LookupException
                || realCause instanceof ReachMaxPendingOpsException
                || realCause instanceof ConnectException)
                && !(realCause instanceof ManagedLedgerException.ManagedLedgerFencedException);
    }

    private CompletableFuture<Void> endTxnInTransactionMetadataStore(TxnID txnID, int txnAction) {
        if (TxnAction.COMMIT.getValue() == txnAction) {
            return updateTxnStatus(txnID, TxnStatus.COMMITTED, COMMITTING, false);
        } else if (TxnAction.ABORT.getValue() == txnAction) {
            return updateTxnStatus(txnID, TxnStatus.ABORTED, ABORTING, false);
        } else {
            return FutureUtil.failedFuture(new InvalidTxnStatusException("Unsupported txnAction " + txnAction));
        }
    }

    private TransactionCoordinatorID getTcIdFromTxnId(TxnID txnId) {
        return new TransactionCoordinatorID(txnId.getMostSigBits());
    }

    @VisibleForTesting
    public Map<TransactionCoordinatorID, TransactionMetadataStore> getStores() {
        return Collections.unmodifiableMap(stores);
    }

    public CompletableFuture<Boolean> verifyTxnOwnership(TxnID txnID, String checkOwner) {
        return getTxnMeta(txnID)
                .thenCompose(meta -> {
                    // owner was null in the old versions or no auth enabled
                    if (meta.getOwner() == null) {
                        return CompletableFuture.completedFuture(true);
                    }
                    if (meta.getOwner().equals(checkOwner)) {
                        return CompletableFuture.completedFuture(true);
                    }
                    return CompletableFuture.completedFuture(false);
                });
    }

    public void close () {
        this.internalPinnedExecutor.shutdown();
        stores.forEach((tcId, metadataStore) ->
            metadataStore.closeAsync().whenComplete((v, ex) -> {
                if (ex != null) {
                    log.error().attr("tcId", tcId).exception(ex).log("Close transaction metadata store");
                } else {
                    log.info().attr("tcId", tcId).log("Removed and closed transaction meta store");
                }
        }));
        stores.clear();
        coordinatorLoadRounds.clear();
        tcOperationBarriers.clear();
    }

    private static final class CoordinatorLoadRound {
        private boolean cancelled;

        synchronized void cancel() {
            cancelled = true;
        }

        synchronized boolean isCancelled() {
            return cancelled;
        }
    }
}
