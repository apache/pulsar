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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.PutResult;
import io.oxia.client.api.Version;
import io.oxia.client.api.options.PutOption;
import io.oxia.client.api.options.defs.OptionOverrideModificationsCount;
import io.oxia.client.api.options.defs.OptionOverrideVersionId;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import lombok.Cleanup;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Finishes the last operation of the copy after the copy has found its queue empty, and before it checks whether
 * operations are pending.
 */
public class MigrationCoordinatorCopyTest {

    private static final String TARGET_URL = "oxia://localhost:6648/default";

    private final Set<String> copiedPaths = ConcurrentHashMap.newKeySet();
    private AsyncOxiaClient oxiaClient;

    @BeforeMethod
    public void setup() {
        copiedPaths.clear();
        oxiaClient = mock(AsyncOxiaClient.class);
        when(oxiaClient.put(anyString(), any(byte[].class), any())).thenAnswer(invocation -> {
            String path = invocation.getArgument(0);
            copiedPaths.add(path);
            return CompletableFuture.completedFuture(putResult(path, invocation.getArgument(2), 0));
        });
    }

    @Test(timeOut = 30_000)
    public void testChildrenListedAfterQueueWasFoundEmptyAreCopied() throws Exception {
        CompletableFuture<Void> listed = new CompletableFuture<>();
        @Cleanup
        LocalMemoryMetadataStore sourceStore = new LocalMemoryMetadataStore("memory:" + UUID.randomUUID(),
                MetadataStoreConfig.builder().build()) {
            @Override
            public CompletableFuture<List<String>> getChildrenFromStore(String path, Set<Option> opts) {
                CompletableFuture<List<String>> children = super.getChildrenFromStore(path, opts);
                return path.equals("/a") ? listed.thenCompose(__ -> children) : children;
            }
        };
        put(sourceStore, "/a/b/c");
        @Cleanup
        MigrationCoordinator coordinator =
                createCoordinator(sourceStore, permits -> new PendingOps(permits, () -> listed.complete(null)));

        coordinator.startMigration();

        assertThat(listed).isCompleted();
        assertThat(copiedPaths).contains("/a/b/c");
        assertThat(phase(sourceStore)).isEqualTo(MigrationPhase.COMPLETED);
    }

    @Test(timeOut = 30_000)
    public void testFailureOfLastWriteFailsMigration() throws Exception {
        @Cleanup
        LocalMemoryMetadataStore sourceStore = new LocalMemoryMetadataStore("memory:" + UUID.randomUUID(),
                MetadataStoreConfig.builder().build());
        put(sourceStore, "/a");
        CompletableFuture<Object> write = new CompletableFuture<>();
        when(oxiaClient.put(eq("/a"), any(byte[].class), any())).thenAnswer(__ -> write);
        CountDownLatch migrationEnded = new CountDownLatch(1);
        CompletableFuture<Boolean> heldUntilEnd = new CompletableFuture<>();
        Thread failingWrite = new Thread(() -> write.completeExceptionally(new MetadataStoreException("write failed")),
                "failing-write");
        @Cleanup
        MigrationCoordinator coordinator =
                createCoordinator(sourceStore, permits -> new PendingOps(permits, failingWrite::start) {
                    @Override
                    public void release() {
                        super.release();
                        if (Thread.currentThread() == failingWrite) {
                            // Whatever the callback does after it has released its permit comes too late
                            try {
                                heldUntilEnd.complete(migrationEnded.await(20, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                heldUntilEnd.completeExceptionally(e);
                            }
                        }
                    }
                });

        try {
            assertThatThrownBy(coordinator::startMigration).hasStackTraceContaining("write failed");
        } finally {
            migrationEnded.countDown();
        }

        assertThat(heldUntilEnd.get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(phase(sourceStore)).isEqualTo(MigrationPhase.FAILED);
    }

    @Test(timeOut = 30_000)
    public void testMigrationFailsIfOxiaDoesNotKeepTheModificationCount() throws Exception {
        @Cleanup
        LocalMemoryMetadataStore sourceStore = new LocalMemoryMetadataStore("memory:" + UUID.randomUUID(),
                MetadataStoreConfig.builder().build());
        put(sourceStore, "/a");
        when(oxiaClient.put(anyString(), any(byte[].class), any())).thenAnswer(invocation -> CompletableFuture
                .completedFuture(putResult(invocation.getArgument(0), invocation.getArgument(2), 1)));
        @Cleanup
        MigrationCoordinator coordinator = createCoordinator(sourceStore, Semaphore::new);

        assertThatThrownBy(coordinator::startMigration)
                .hasStackTraceContaining("modification count 1 instead of 0 (Oxia 0.15.3 or later is required)");

        assertThat(phase(sourceStore)).isEqualTo(MigrationPhase.FAILED);
    }

    /**
     * Finishes the last pending operation when the copy checks for pending operations, before it gets the answer.
     */
    private static class PendingOps extends Semaphore {
        private final int permits;
        private final Runnable finishLastOp;
        private boolean finished;

        PendingOps(int permits, Runnable finishLastOp) {
            super(permits);
            this.permits = permits;
            this.finishLastOp = finishLastOp;
        }

        @Override
        public int availablePermits() {
            if (!finished && super.availablePermits() == permits - 1) {
                finished = true;
                finishLastOp.run();
                try {
                    assertThat(tryAcquire(permits, 10, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                release(permits);
            }
            return super.availablePermits();
        }
    }

    private MigrationCoordinator createCoordinator(LocalMemoryMetadataStore sourceStore, IntFunction<Semaphore> factory)
            throws MetadataStoreException {
        return new MigrationCoordinator(sourceStore, TARGET_URL, Duration.ofSeconds(1), oxiaClient) {
            @Override
            Semaphore createPendingOpsSemaphore(int permits) {
                return factory.apply(permits);
            }
        };
    }

    /** What Oxia returns for a put with the version ID and the modification count to store. */
    private static PutResult putResult(String key, Set<PutOption> options, long modificationsCountOffset) {
        long versionId = 0;
        long modificationsCount = 0;
        for (PutOption option : options) {
            if (option instanceof OptionOverrideVersionId override) {
                versionId = override.overrideVersionId();
            } else if (option instanceof OptionOverrideModificationsCount override) {
                modificationsCount = override.overrideModificationsCount();
            }
        }
        return new PutResult(key, new Version(versionId, 0, 0, modificationsCount + modificationsCountOffset,
                Optional.empty(), Optional.empty()));
    }

    private static void put(LocalMemoryMetadataStore store, String path) {
        store.put(path, "value".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
    }

    private static MigrationPhase phase(LocalMemoryMetadataStore store) {
        return store.getMetadataCache(MigrationState.class).get(MigrationState.MIGRATION_FLAG_PATH).join()
                .orElseThrow().getPhase();
    }
}
