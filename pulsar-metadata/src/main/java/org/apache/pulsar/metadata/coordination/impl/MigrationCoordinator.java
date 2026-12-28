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
package org.apache.pulsar.metadata.coordination.impl;

import com.google.common.annotations.VisibleForTesting;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.options.defs.OptionOverrideModificationsCount;
import io.oxia.client.api.options.defs.OptionOverrideVersionId;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore.SequencedNode;
import org.apache.pulsar.metadata.impl.oxia.OxiaMetadataStoreProvider;

/**
 * Coordinates metadata store migration process.
 *
 * <p>The coordinator owns an Oxia client for the target store; {@link #close()} must be called once the
 * coordinator is no longer needed.
 */
@Slf4j
public class MigrationCoordinator implements AutoCloseable {
    private final MetadataStore sourceStore;
    private final String targetUrl;
    private final AsyncOxiaClient oxiaClient;
    private final MetadataCache<MigrationState> migrationStateCache;
    private final AtomicBoolean closed = new AtomicBoolean();

    private static final int MAX_PENDING_OPS = 1000;

    public MigrationCoordinator(MetadataStore sourceStore, String targetUrl) throws MetadataStoreException {
        this(sourceStore, targetUrl, null);
    }

    /**
     * @param oxiaClient the Oxia client for the target store, or {@code null} to create one from {@code targetUrl}.
     *                   The coordinator takes ownership of the client and closes it in {@link #close()}.
     */
    @VisibleForTesting
    MigrationCoordinator(MetadataStore sourceStore, String targetUrl, AsyncOxiaClient oxiaClient)
            throws MetadataStoreException {
        this.sourceStore = sourceStore;
        this.targetUrl = targetUrl;
        this.migrationStateCache = sourceStore.getMetadataCache(MigrationState.class);

        if (!targetUrl.startsWith("oxia://")) {
            throw new MetadataStoreException("Expected target metadata store to be Oxia");
        }

        // Create the client last, so that no client is leaked if a check above fails
        this.oxiaClient = oxiaClient != null ? oxiaClient : new OxiaMetadataStoreProvider().getOxiaClient(targetUrl);
    }

    /**
     * Close the Oxia client of the target store. Calling this method more than once has no effect.
     */
    @Override
    public void close() throws MetadataStoreException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            oxiaClient.close();
        } catch (Exception e) {
            throw new MetadataStoreException(e);
        }
    }

    /**
     * Start the migration process.
     *
     * @throws Exception if migration fails
     */
    public void startMigration() throws Exception {
        log.info("=== Starting Migration ===");
        log.info("Source: {} (current)", sourceStore.getClass().getSimpleName());
        log.info("Target: {}", targetUrl);

        try {
            // 1. Create migration flag
            setInitialMigrationPhase();

            // 2. Wait for participants to prepare
            waitForPreparation();

            // 3. Copy persistent data
            updatePhase(MigrationPhase.COPYING);
            copyPersistentData();

            // 4. Set state to completed
            updatePhase(MigrationPhase.COMPLETED);

            log.info("=== Migration Complete ===");
        } catch (Exception e) {
            log.error("Migration failed", e);
            updatePhase(MigrationPhase.FAILED);
            throw e;
        }
    }

    private void setInitialMigrationPhase() throws MetadataStoreException {
        try {
            sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                    ObjectMapperFactory.getMapper().writer()
                            .writeValueAsBytes(new MigrationState(MigrationPhase.PREPARATION, targetUrl)),
                    Optional.of(-1L)).get();
        } catch (Exception e) {
            throw new MetadataStoreException(e);
        }
    }

    private void updatePhase(MigrationPhase phase) throws MetadataStoreException {
        try {
            migrationStateCache.put(MigrationState.MIGRATION_FLAG_PATH,
                    new MigrationState(phase, targetUrl), EnumSet.noneOf(CreateOption.class)).get();
        } catch (Exception e) {
            throw new MetadataStoreException(e);
        }
    }

    private void waitForPreparation() throws Exception {
        log.info("Waiting for all participants to prepare...");

        long startTime = System.currentTimeMillis();
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .mandatoryStop(Duration.ofSeconds(60))
                .maxBackoff(Duration.ofSeconds(60)).build();
        while (System.currentTimeMillis() - startTime < 60_000) {
            List<String> pending = sourceStore.getChildren(MigrationState.PARTICIPANTS_PATH).get();
            if (pending.isEmpty()) {
                log.info("All migration participants ready");
                return;
            }

            log.info("Waiting for participants to prepare. pending: {}", pending);
            Thread.sleep(backoff.next().toMillis());
        }

        log.error("Failed to wait for all participants to prepare. pending participants: {}",
                sourceStore.getChildren(MigrationState.PARTICIPANTS_PATH).get());
    }

    private void copyPersistentData() throws Exception {
        log.info("Starting persistent data copy...");

        AtomicLong copiedCount = new AtomicLong(0);
        Semaphore semaphore = new Semaphore(MAX_PENDING_OPS);
        AtomicReference<Throwable> exception = new AtomicReference<>();

        // Bootstrap first level
        BlockingQueue<String> workQueue = new LinkedBlockingQueue<>(getChildren("/").get());

        while (true) {
            String path = workQueue.poll(1, TimeUnit.SECONDS);
            if (path == null) {
                // Wait until all pending ops are done
                if (semaphore.availablePermits() != MAX_PENDING_OPS) {
                    continue;
                } else {
                    break;
                }
            }

            semaphore.acquire();
            copy(path).whenComplete((res, e) -> {
                semaphore.release();
                if (e != null) {
                    exception.compareAndSet(null, e);
                }

                copiedCount.incrementAndGet();
            });

            semaphore.acquire();
            getChildren(path).whenComplete((res, e) -> {
                if (e != null) {
                    exception.compareAndSet(null, e);
                } else {
                    workQueue.addAll(res);
                }

                semaphore.release();
            });

            if (exception.get() != null) {
                break;
            }
        }

        if (exception.get() != null) {
            throw new Exception(exception.get());
        }

        log.info("All data copied. total records={}", copiedCount.get());
    }

    private CompletableFuture<List<String>> getChildren(String parent) {
        // The copy has to be complete, so don't use the cached children, which can miss a node
        return sourceStore.getChildrenFromStore(parent)
                .thenApply(list -> list.stream().map(x -> {
                    if ("/".equals(parent)) {
                        return "/" + x;
                    } else {
                        return parent + "/" + x;
                    }
                }).toList());
    }

    private CompletableFuture<Void> copy(String path) {
        return readNode(path)
                .thenCompose(optionalNode -> {
                    // Ignore ephemeral at this point
                    if (optionalNode.isEmpty() || optionalNode.get().node().getStat().isEphemeral()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    var node = optionalNode.get();
                    long version = node.node().getStat().getVersion();
                    // Oxia numbers a sequential node from the modification count of its parent
                    long modificationsCount = Math.max(version, node.nextSequenceNumber());
                    return oxiaClient.put(path, node.node().getValue(),
                            Set.of(new OptionOverrideVersionId(version),
                                    new OptionOverrideModificationsCount(modificationsCount))
                    ).thenAccept(result -> {
                        var stored = result.version();
                        if (stored.versionId() != version || stored.modificationsCount() != modificationsCount) {
                            throw new CompletionException(new MetadataStoreException("Oxia didn't keep the version of "
                                    + path + ": version ID " + stored.versionId() + " instead of " + version
                                    + ", modification count " + stored.modificationsCount() + " instead of "
                                    + modificationsCount + " (Oxia 0.15.3 or later is required)"));
                        }
                        if (log.isDebugEnabled()) {
                            log.debug("--- Copied {}", path);
                        }
                    });
                });
    }

    private CompletableFuture<Optional<SequencedNode>> readNode(String path) {
        // ZooKeeper is the only store that a migration starts from, and the only one with sequence numbers to keep here
        MetadataStore store = sourceStore instanceof DualMetadataStore dualStore
                ? dualStore.getSourceStore() : sourceStore;
        if (store instanceof ZKMetadataStore zkStore) {
            return zkStore.getSequencedNode(path);
        }
        return sourceStore.get(path).thenApply(result -> result.map(node -> new SequencedNode(node, 0)));
    }
}
