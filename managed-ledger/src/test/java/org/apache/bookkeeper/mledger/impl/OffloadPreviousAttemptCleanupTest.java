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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * Verifies when a new offload attempt deletes the data of an earlier attempt for the same ledger. An attempt that looks
 * incomplete in the metadata held by the broker can be complete in the metadata store, so its data must be kept until
 * the metadata write of the new attempt has succeeded.
 */
public class OffloadPreviousAttemptCleanupTest extends MockedBookKeeperTestCase {

    private static final String LEDGER_NAME = "offload_previous_attempt";
    private static final String LEDGER_PATH = "/managed-ledgers/" + LEDGER_NAME;

    @Test(timeOut = 60000)
    public void testCompletedOffloadIsKeptWhenReplyOfCompletionWasLost() throws Exception {
        OutageMetadataStore store = new OutageMetadataStore(metadataStore);
        AttemptTrackingOffloader offloader = new AttemptTrackingOffloader();
        ManagedLedgerConfig config = offloadConfig(offloader);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl outageFactory = new ManagedLedgerFactoryImpl(store, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore metaStore, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, metaStore, config, withoutRetryDelays(scheduledExecutor), name,
                        ownershipChecker);
            }
        };
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) outageFactory.open(LEDGER_NAME, config);
        long ledgerId = addEntriesInTwoLedgers(ledger);

        // The outage starts when the data is offloaded: the write that completes the offload is committed but its reply
        // is lost, and all of its retries fail.
        offloader.afterOffload = () -> store.outage = true;
        assertThatThrownBy(() -> ledger.offloadPrefix(ledger.getLastConfirmedEntry()))
                .as("offload during the outage")
                .hasRootCauseMessage("metadata store is unavailable");
        store.outage = false;
        offloader.afterOffload = () -> { };

        // The broker doesn't know yet that its metadata is stale. The first write of the next offload finds out.
        assertThat(ledger.getState().isFenced()).as("the managed ledger is fenced before the next offload").isFalse();
        assertThatThrownBy(() -> ledger.offloadPrefix(ledger.getLastConfirmedEntry()))
                .as("offload with stale metadata")
                .isInstanceOf(ManagedLedgerFencedException.class);

        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(LEDGER_NAME, config);
        OffloadContext stored = reopened.getLedgersInfo().get(ledgerId).getOffloadContext();
        assertThat(stored.isComplete()).as("the stored metadata marks the offload as complete").isTrue();
        assertThat(offloader.storedAttempts)
                .as("attempts whose data is in the tiered storage")
                .containsExactly(uuidOf(stored));
    }

    @Test(timeOut = 60000)
    public void testFailedAttemptIsDeletedOnlyAfterMetadataWriteSucceeds() throws Exception {
        AttemptTrackingOffloader offloader = new AttemptTrackingOffloader();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(LEDGER_NAME, offloadConfig(offloader));
        long ledgerId = addEntriesInTwoLedgers(ledger);

        offloader.result = CompletableFuture.failedFuture(new Exception("injected offloader failure"));
        assertThatThrownBy(() -> ledger.offloadPrefix(ledger.getLastConfirmedEntry()))
                .as("first attempt")
                .hasRootCauseMessage("injected offloader failure");
        UUID firstAttempt = uuidOf(ledger.getLedgersInfo().get(ledgerId).getOffloadContext());
        offloader.result = CompletableFuture.completedFuture(null);

        metadataStore.failConditional(new MetadataStoreException("injected metadata store failure"),
                (op, path) -> op == FaultInjectionMetadataStore.OperationType.PUT && path.equals(LEDGER_PATH));
        assertThatThrownBy(() -> ledger.offloadPrefix(ledger.getLastConfirmedEntry()))
                .as("second attempt, whose first metadata write fails")
                .hasRootCauseMessage("injected metadata store failure");
        assertThat(offloader.storedAttempts)
                .as("the metadata still refers to the first attempt")
                .containsExactly(firstAttempt);

        ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        OffloadContext completed = ledger.getLedgersInfo().get(ledgerId).getOffloadContext();
        assertThat(completed.isComplete()).as("the third attempt completes").isTrue();
        Awaitility.await().untilAsserted(() -> assertThat(offloader.storedAttempts)
                .as("the data of the first attempt is deleted")
                .containsExactly(uuidOf(completed)));
    }

    private static ManagedLedgerConfig offloadConfig(AttemptTrackingOffloader offloader) {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        return config;
    }

    /** Returns the id of the first ledger, which is closed and can be offloaded. */
    private static long addEntriesInTwoLedgers(ManagedLedgerImpl ledger) throws Exception {
        for (int i = 0; i < 15; i++) {
            ledger.addEntry(new byte[] {1});
        }
        return ledger.getLedgersInfoAsList().get(0).getLedgerId();
    }

    private static UUID uuidOf(OffloadContext context) {
        return new UUID(context.getUidMsb(), context.getUidLsb());
    }

    /** The retries of the write that completes an offload take up to 17 minutes, so run them without a delay. */
    private static OrderedScheduler withoutRetryDelays(OrderedScheduler scheduler) {
        OrderedScheduler immediate = spy(scheduler);
        doAnswer(inv -> scheduler.scheduleOrdered(inv.<Object>getArgument(0), inv.<Runnable>getArgument(1), 0,
                TimeUnit.MILLISECONDS))
                .when(immediate).scheduleOrdered(any(), any(Runnable.class), anyLong(), any(TimeUnit.class));
        return immediate;
    }

    /** Commits the first write of the managed ledger metadata in an outage, but fails it and all later ones. */
    private static class OutageMetadataStore extends FaultInjectionMetadataStore {
        private final AtomicBoolean replyLost = new AtomicBoolean();
        private volatile boolean outage;

        OutageMetadataStore(MetadataStoreExtended store) {
            super(store);
        }

        @Override
        public CompletableFuture<Stat> put(String path, byte[] value, Optional<Long> expectedVersion,
                                           Set<Option> opts) {
            if (!outage || !path.equals(LEDGER_PATH)) {
                return super.put(path, value, expectedVersion, opts);
            }
            CompletableFuture<Stat> unavailable =
                    CompletableFuture.failedFuture(new MetadataStoreException("metadata store is unavailable"));
            return replyLost.compareAndSet(false, true)
                    ? super.put(path, value, expectedVersion, opts).thenCompose(stat -> unavailable)
                    : unavailable;
        }
    }

    /** Tracks the stored data by attempt, like the real offloaders, which use the UUID in the names of the objects. */
    private static class AttemptTrackingOffloader extends OffloadPrefixTest.MockLedgerOffloader {
        private final Set<UUID> storedAttempts = ConcurrentHashMap.newKeySet();
        private volatile CompletableFuture<Void> result = CompletableFuture.completedFuture(null);
        private volatile Runnable afterOffload = () -> { };

        @Override
        public CompletableFuture<Void> offload(ReadHandle ledger, UUID uuid, Map<String, String> extraMetadata) {
            storedAttempts.add(uuid);
            afterOffload.run();
            return result;
        }

        @Override
        public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uuid,
                                                       Map<String, String> offloadDriverMetadata) {
            storedAttempts.remove(uuid);
            return CompletableFuture.completedFuture(null);
        }
    }
}
