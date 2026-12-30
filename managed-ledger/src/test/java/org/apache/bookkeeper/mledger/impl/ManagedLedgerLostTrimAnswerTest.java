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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerLostTrimAnswerTest extends MockedBookKeeperTestCase {

    @DataProvider
    public Object[][] lostTrimAnswerErrors() {
        return new Object[][] {
                {"bad-version", new BadVersionException("sent again after a connection loss")},
                {"transient-read", new BadVersionException("lost answer followed by a failed read")},
                {"uncertain", new MetadataStoreException("connection lost before the answer arrived")}
        };
    }

    @Test(timeOut = 30_000, dataProvider = "lostTrimAnswerErrors")
    public void trimmedLedgerIsDeletedWhenAnswerIsLost(String errorType, MetadataStoreException error)
            throws Exception {
        String name = "lost-trim-answer-" + errorType;
        String path = "/managed-ledgers/" + name;
        FaultInjectionMetadataStore store = spy(metadataStore);
        ManagedLedgerFactoryImpl storeFactory = new ManagedLedgerFactoryImpl(store, bkc);
        try {
            ManagedLedgerConfig config = initManagedLedgerConfig(new ManagedLedgerConfig()).setMaxEntriesPerLedger(2)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) storeFactory.open(name, config);
            for (int i = 0; i < 3; i++) {
                ledger.addEntry(("entry-" + i).getBytes());
            }
            assertThat(ledger.getLedgersInfo()).hasSize(2);
            long trimmedLedgerId = ledger.getLedgersInfo().firstKey();

            // The metadata store applies the trim update, and the answer is lost before it reaches the broker.
            doAnswer(invocation -> {
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> update = (CompletableFuture<Stat>) invocation.callRealMethod();
                return update.thenCompose(stat -> CompletableFuture.failedFuture(error));
            }).doCallRealMethod().when(store).put(eq(path), any(byte[].class), any());
            if ("transient-read".equals(errorType)) {
                doReturn(CompletableFuture.failedFuture(new MetadataStoreException("temporary read failure")))
                        .doCallRealMethod().when(store).get(eq(path), any());
            }
            config.setRetentionTime(0, TimeUnit.SECONDS).setRetentionSizeInMB(0);
            CompletableFuture<Void> trim = new CompletableFuture<>();
            ledger.internalTrimConsumedLedgers(trim);
            trim.get(5, TimeUnit.SECONDS);

            assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.LedgerOpened);
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(bkc.getLedgers()).doesNotContain(trimmedLedgerId));

            // The managed ledger is not fenced, and deleting the topic leaves no ledger in BookKeeper.
            assertThatCode(ledger::close).doesNotThrowAnyException();
            ledger = (ManagedLedgerImpl) storeFactory.open(name, config);
            ledger.delete();
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(bkc.getLedgers()).isEmpty());
        } finally {
            storeFactory.shutdown();
        }
    }

    @Test(timeOut = 30_000)
    public void uncommittedBadVersionStillFences() throws Exception {
        String name = "uncommitted-bad-version";
        String path = "/managed-ledgers/" + name;
        FaultInjectionMetadataStore store = spy(metadataStore);
        ManagedLedgerFactoryImpl storeFactory = new ManagedLedgerFactoryImpl(store, bkc);
        try {
            ManagedLedgerConfig config = initManagedLedgerConfig(new ManagedLedgerConfig()).setMaxEntriesPerLedger(2)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) storeFactory.open(name, config);
            for (int i = 0; i < 3; i++) {
                ledger.addEntry(("entry-" + i).getBytes());
            }
            Set<Long> ledgerIds = Set.copyOf(bkc.getLedgers());
            assertThat(ledgerIds).hasSize(2);

            // The write fails before it is applied, so the stored metadata does not match the attempted trim.
            doReturn(CompletableFuture.failedFuture(new BadVersionException("conflicting metadata update")))
                    .when(store).put(eq(path), any(byte[].class), any());
            config.setRetentionTime(0, TimeUnit.SECONDS).setRetentionSizeInMB(0);
            CompletableFuture<Void> trim = new CompletableFuture<>();
            ledger.internalTrimConsumedLedgers(trim);
            assertThatThrownBy(() -> trim.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(ManagedLedgerException.BadVersionException.class);

            assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.Fenced);
            assertThat(bkc.getLedgers()).containsExactlyInAnyOrderElementsOf(ledgerIds);
            assertThatThrownBy(ledger::close).isInstanceOf(ManagedLedgerFencedException.class);
        } finally {
            storeFactory.shutdown();
        }
    }

    @DataProvider
    public Object[][] readFailures() {
        return new Object[][] {
                {false, new BadVersionException("answer lost")},
                {true, new BadVersionException("answer lost")},
                {false, new MetadataStoreException("answer lost")},
                {true, new MetadataStoreException("answer lost")}
        };
    }

    @Test(timeOut = 30_000, dataProvider = "readFailures")
    public void failedReadBackOnlyFencesOnBadVersion(boolean stalled, MetadataStoreException error) throws Exception {
        String name = "failed-trim-read-back";
        String path = "/managed-ledgers/" + name;
        FaultInjectionMetadataStore store = spy(metadataStore);
        ManagedLedgerFactoryImpl storeFactory = new ManagedLedgerFactoryImpl(store, bkc);
        try {
            ManagedLedgerConfig config = initManagedLedgerConfig(new ManagedLedgerConfig()).setMaxEntriesPerLedger(3)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) storeFactory.open(name, config);
            for (int i = 0; i < 4; i++) {
                ledger.addEntry(("entry-" + i).getBytes(UTF_8));
            }
            var existing = ledger.openCursor("active", InitialPosition.Latest);
            ledger.addEntry("retained".getBytes(UTF_8));
            Set<Long> ledgerIds = Set.copyOf(bkc.getLedgers());
            assertThat(ledgerIds).hasSize(2);

            doAnswer(invocation -> {
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> update = (CompletableFuture<Stat>) invocation.callRealMethod();
                return update.thenCompose(stat -> CompletableFuture.failedFuture(error));
            }).doCallRealMethod().when(store).put(eq(path), any(byte[].class), any());
            config.setMetadataOperationsTimeoutSeconds(1);
            doReturn(stalled ? new CompletableFuture<>()
                    : CompletableFuture.failedFuture(new MetadataStoreException("metadata service unavailable")))
                    .when(store).get(eq(path), any());
            config.setRetentionTime(0, TimeUnit.SECONDS).setRetentionSizeInMB(0);
            CompletableFuture<Void> trim = new CompletableFuture<>();
            ledger.internalTrimConsumedLedgers(trim);
            assertThatThrownBy(() -> trim.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(error instanceof BadVersionException
                            ? ManagedLedgerException.BadVersionException.class
                            : ManagedLedgerException.MetaStoreException.class)
                    .hasRootCause(error);

            assertThat(ledger.metadataMutex.tryLock()).isTrue();
            ledger.metadataMutex.unlock();
            assertThat(ledger.trimmerMutex.tryLock()).isTrue();
            ledger.trimmerMutex.unlock();
            assertThat(bkc.getLedgers()).containsExactlyInAnyOrderElementsOf(ledgerIds);
            if (error instanceof BadVersionException) {
                assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.Fenced);
                assertThatThrownBy(ledger::close).isInstanceOf(ManagedLedgerFencedException.class);
                return;
            }

            // The existing reader must keep consuming without a reload or another write.
            doCallRealMethod().when(store).get(eq(path), any());
            assertNextEntry(existing, "retained");
            // The trim committed. A new reader must not see the first ledger again.
            assertNextEntry(ledger.openCursor("reader", InitialPosition.Earliest), "entry-3");
        } finally {
            storeFactory.shutdown();
        }
    }

    private static void assertNextEntry(ManagedCursor cursor, String expected) throws Exception {
        var entry = cursor.readEntries(1).get(0);
        try {
            assertThat(entry.getData()).isEqualTo(expected.getBytes(UTF_8));
        } finally {
            entry.release();
        }
    }
}
