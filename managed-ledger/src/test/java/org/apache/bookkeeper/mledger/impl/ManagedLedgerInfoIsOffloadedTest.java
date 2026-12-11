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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.MLDataFormats.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

public class ManagedLedgerInfoIsOffloadedTest extends MockedBookKeeperTestCase {

    record DeleteCall(long ledgerId, UUID uuid) {}

    static class RecordingOffloader extends OffloadPrefixTest.MockLedgerOffloader {
        final Set<Long> failing = ConcurrentHashMap.newKeySet();
        final Set<Long> held = ConcurrentHashMap.newKeySet();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        final Set<DeleteCall> deleteCalls = ConcurrentHashMap.newKeySet();

        @Override
        public CompletableFuture<Void> offload(ReadHandle ledger, UUID uuid, Map<String, String> extraMetadata) {
            if (failing.contains(ledger.getId())) {
                return CompletableFuture.failedFuture(new Exception("upload failed"));
            }
            if (held.contains(ledger.getId())) {
                return release.thenCompose(__ -> super.offload(ledger, uuid, extraMetadata));
            }
            return super.offload(ledger, uuid, extraMetadata);
        }

        @Override
        public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uuid, Map<String, String> metadata) {
            deleteCalls.add(new DeleteCall(ledgerId, uuid));
            offloads.remove(ledgerId, uuid);
            return CompletableFuture.completedFuture(null);
        }
    }

    private static ManagedLedgerConfig config(RecordingOffloader offloader) {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        return config;
    }

    private ManagedLedgerImpl openWithThreeLedgers(String name, ManagedLedgerConfig config) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        for (int i = 0; i < 25; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        assertThat(ledger.getLedgersInfoAsList()).as("ledgers").hasSize(3);
        return ledger;
    }

    @Test
    public void testFailedOffloadIsNotReportedAsOffloaded() throws Exception {
        RecordingOffloader offloader = new RecordingOffloader();
        ManagedLedgerImpl ledger = openWithThreeLedgers("failed_offload", config(offloader));
        long failedLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        long offloadedLedger = ledger.getLedgersInfoAsList().get(1).getLedgerId();
        offloader.failing.add(failedLedger);

        assertThatThrownBy(() -> ledger.offloadPrefix(ledger.getLastConfirmedEntry()))
                .isInstanceOf(ManagedLedgerException.class);

        LedgerInfo failed = ledger.getLedgersInfo().get(failedLedger);
        assertThat(failed.hasOffloadContext()).as("failed ledger has an offload context").isTrue();
        assertThat(failed.getOffloadContext().getComplete()).as("failed ledger offload complete").isFalse();

        ManagedLedgerInternalStats stats = ledger.getManagedLedgerInternalStats(false).get();
        assertThat(statsFor(stats, failedLedger).offloaded).as("internal stats: failed ledger").isFalse();
        assertThat(statsFor(stats, offloadedLedger).offloaded).as("internal stats: offloaded ledger").isTrue();

        ManagedLedgerInfo info = factory.getManagedLedgerInfo("failed_offload");
        assertThat(infoFor(info, offloadedLedger).isOffloaded).as("managed ledger info: offloaded ledger").isTrue();
        assertThat(infoFor(info, failedLedger).offloadedContextUuid)
                .as("managed ledger info keeps the UUID of the last attempt")
                .isEqualTo(uuid(failed).toString());
        assertThat(infoFor(info, failedLedger).isOffloaded)
                .as("managed ledger info: ledger %d whose offload failed", failedLedger)
                .isFalse();
    }

    @Test
    public void testRunningOffloadIsNotReportedAsOffloaded() throws Exception {
        RecordingOffloader offloader = new RecordingOffloader();
        ManagedLedgerImpl ledger = openWithThreeLedgers("running_offload", config(offloader));
        long runningLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        offloader.held.add(runningLedger);

        OffloadPrefixTest.OffloadCallbackPromise promise = new OffloadPrefixTest.OffloadCallbackPromise();
        ledger.asyncOffloadPrefix(ledger.getLastConfirmedEntry(), promise, null);
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(() -> ledger.getLedgersInfo().get(runningLedger).hasOffloadContext());

        ManagedLedgerInfo.LedgerInfo whileRunning =
                infoFor(factory.getManagedLedgerInfo("running_offload"), runningLedger);
        assertThat(whileRunning.offloadedContextUuid).as("UUID of the running attempt").isNotNull();

        offloader.release.complete(null);
        promise.get(10, TimeUnit.SECONDS);
        assertThat(infoFor(factory.getManagedLedgerInfo("running_offload"), runningLedger).isOffloaded)
                .as("managed ledger info: ledger %d after its offload completed", runningLedger)
                .isTrue();
        assertThat(whileRunning.isOffloaded)
                .as("managed ledger info: ledger %d while its offload runs", runningLedger)
                .isFalse();
    }

    @Test
    public void testDeleteOfClosedLedgerCleansUpObjectsOfFailedOffloadAttempt() throws Exception {
        RecordingOffloader offloader = new RecordingOffloader();
        ManagedLedgerConfig config = config(offloader);
        ManagedLedgerImpl ledger = openWithThreeLedgers("delete_after_failed_offload", config);
        long failedLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        long offloadedLedger = ledger.getLedgersInfoAsList().get(1).getLedgerId();
        offloader.failing.add(failedLedger);
        assertThatThrownBy(() -> ledger.offloadPrefix(ledger.getLastConfirmedEntry()))
                .isInstanceOf(ManagedLedgerException.class);
        UUID failedUuid = uuid(ledger.getLedgersInfo().get(failedLedger));
        UUID offloadedUuid = uuid(ledger.getLedgersInfo().get(offloadedLedger));
        // the factory deletes a managed ledger that is not open through deleteManagedLedger()
        ledger.close();

        factory.delete("delete_after_failed_offload", CompletableFuture.completedFuture(config));

        assertThat(offloader.deleteCalls).as("deleted offloaded objects").contains(
                new DeleteCall(offloadedLedger, offloadedUuid),
                new DeleteCall(failedLedger, failedUuid));
    }

    private static UUID uuid(LedgerInfo li) {
        return new UUID(li.getOffloadContext().getUidMsb(), li.getOffloadContext().getUidLsb());
    }

    private static ManagedLedgerInternalStats.LedgerInfo statsFor(ManagedLedgerInternalStats stats, long id) {
        return stats.ledgers.stream().filter(l -> l.ledgerId == id).findFirst().orElseThrow();
    }

    private static ManagedLedgerInfo.LedgerInfo infoFor(ManagedLedgerInfo info, long id) {
        return info.ledgers.stream().filter(l -> l.ledgerId == id).findFirst().orElseThrow();
    }
}
