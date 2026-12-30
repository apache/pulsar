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
package org.apache.pulsar.metadata.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.charset.StandardCharsets;
import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Tests which writes the preparation of a migration waits for. */
@Test(groups = "metadata")
public class DualMetadataStoreWriteAdmissionTest {
    private static final String PATH = "/write-admission";
    private static final MetadataStoreConfig CONFIG = MetadataStoreConfig.builder().build();

    @DataProvider
    public Object[][] writes() {
        Function<MetadataStore, CompletableFuture<?>> put = store ->
                store.put(PATH, "new".getBytes(StandardCharsets.UTF_8), Optional.empty());
        Function<MetadataStore, CompletableFuture<?>> delete = store -> store.delete(PATH, Optional.empty());
        Function<MetadataStore, CompletableFuture<?>> deleteRecursive = store -> store.deleteRecursive(PATH);
        return new Object[][] {{"put", put, "new"}, {"delete", delete, null},
                {"deleteRecursive", deleteRecursive, null}};
    }

    /**
     * The data is copied once all participants have acknowledged the preparation. So this store must not do it while a
     * write is on its way to the source store.
     */
    @Test(dataProvider = "writes")
    public void testPreparationWaitsForAnAdmittedWrite(String name, Function<MetadataStore, CompletableFuture<?>> write,
                                                       String expected) throws Exception {
        var source = new LocalMemoryMetadataStore("memory:local", CONFIG);
        try (var dual = new PausingStore(source)) {
            dual.put(PATH, "old".getBytes(StandardCharsets.UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);

            dual.pauseAdmittedWrites = true;
            CompletableFuture<?> written = CompletableFuture.supplyAsync(() -> write.apply(dual))
                    .thenCompose(future -> future);
            try {
                assertThat(dual.paused.await(10, TimeUnit.SECONDS)).isTrue();
                startPreparation(source);
                // One of the two happens: the store waits for the write, or it overlooks it and acknowledges
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() ->
                        dual.waiting.getCount() == 0 || participants(source) == 0);
                assertThat(participants(source)).as("participants that haven't acknowledged").isEqualTo(1);
            } finally {
                dual.resume.countDown();
            }
            written.get(10, TimeUnit.SECONDS);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> participants(source) == 0);
            assertThat(source.get(PATH).get(10, TimeUnit.SECONDS)
                    .map(result -> new String(result.getValue(), StandardCharsets.UTF_8)).orElse(null))
                    .isEqualTo(expected);
        }
    }

    /**
     * The preparation doesn't know of a write that isn't counted yet, so it doesn't wait for it. The write must find
     * the changed phase after it is counted.
     */
    @Test(dataProvider = "writes")
    public void testWriteCountedAfterThePreparationIsRefused(String name,
                                                             Function<MetadataStore, CompletableFuture<?>> write,
                                                             String expected) throws Exception {
        var source = new LocalMemoryMetadataStore("memory:local", CONFIG);
        try (var dual = new PausingStore(source)) {
            dual.put(PATH, "old".getBytes(StandardCharsets.UTF_8), Optional.empty()).get(10, TimeUnit.SECONDS);

            dual.pauseWritesBeforeCount = true;
            CompletableFuture<?> written = CompletableFuture.supplyAsync(() -> write.apply(dual))
                    .thenCompose(future -> future);
            try {
                assertThat(dual.paused.await(10, TimeUnit.SECONDS)).isTrue();
                startPreparation(source);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> participants(source) == 0);
            } finally {
                dual.resume.countDown();
            }
            assertThatThrownBy(() -> written.get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .cause().isInstanceOf(IllegalStateException.class)
                    .hasMessage("Write operations not allowed during migrations");
            assertThat(dual.getPendingSourceWriteCount()).isZero();
            assertThat(source.get(PATH).get(10, TimeUnit.SECONDS).orElseThrow().getValue())
                    .isEqualTo("old".getBytes(StandardCharsets.UTF_8));
        }
    }

    @DataProvider
    public Object[][] failingWrites() {
        Set<Option> failingOptions = new AbstractSet<>() {
            @Override
            public boolean contains(Object option) {
                throw new IllegalStateException("options");
            }

            @Override
            public Iterator<Option> iterator() {
                throw new IllegalStateException("options");
            }

            @Override
            public int size() {
                return 1;
            }
        };
        Function<MetadataStore, CompletableFuture<?>> deleteNull = store -> store.delete(null, Optional.empty());
        Function<MetadataStore, CompletableFuture<?>> put = store ->
                store.put(PATH, new byte[0], Optional.empty(), failingOptions);
        return new Object[][] {{"delete without a path", deleteNull, NullPointerException.class},
                {"put with failing options", put, IllegalStateException.class}};
    }

    /** A write that fails before it reaches the source store must not hold up a later preparation. */
    @Test(dataProvider = "failingWrites")
    public void testFailedWriteIsNotLeftPending(String name, Function<MetadataStore, CompletableFuture<?>> write,
                                                Class<? extends Exception> expectedCause) throws Exception {
        var source = new LocalMemoryMetadataStore("memory:local", CONFIG);
        try (var dual = new DualMetadataStore(source, CONFIG)) {
            CompletableFuture<?> written = write.apply(dual);
            assertThatThrownBy(() -> written.get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(expectedCause);
            assertThat(dual.getPendingSourceWriteCount()).isZero();
            startPreparation(source);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> participants(source) == 0);
        }
    }

    private static int participants(MetadataStore source) {
        return source.getChildren(MigrationState.PARTICIPANTS_PATH).join().size();
    }

    private static void startPreparation(MetadataStore source) throws Exception {
        source.put(MigrationState.MIGRATION_FLAG_PATH, ObjectMapperFactory.getMapper().writer().writeValueAsBytes(
                new MigrationState(MigrationPhase.PREPARATION, "memory:" + UUID.randomUUID())), Optional.empty())
                .get(10, TimeUnit.SECONDS);
    }

    /** Pauses a write before it is counted, or between its admission and the source store. */
    private static final class PausingStore extends DualMetadataStore {
        private final CountDownLatch paused = new CountDownLatch(1);
        private final CountDownLatch resume = new CountDownLatch(1);
        private final CountDownLatch waiting = new CountDownLatch(1);
        private volatile boolean pauseWritesBeforeCount;
        private volatile boolean pauseAdmittedWrites;

        private PausingStore(MetadataStore source) throws MetadataStoreException {
            super(source, CONFIG);
        }

        @Override
        void onBeforeSourceWriteCount() {
            if (pauseWritesBeforeCount) {
                pause();
            }
        }

        @Override
        void onSourceWriteAdmitted() {
            if (pauseAdmittedWrites) {
                pause();
            }
        }

        private void pause() {
            paused.countDown();
            try {
                assertThat(resume.await(30, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }

        @Override
        void onWaitingForSourceWrites() {
            waiting.countDown();
        }
    }
}
