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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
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
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * The offload state that {@link ManagedLedgerFactoryImpl#getManagedLedgerInfo(String)} reports for each ledger, and
 * the offloaded objects that deleting a managed ledger that is not open removes.
 */
public class ManagedLedgerInfoIsOffloadedTest extends MockedBookKeeperTestCase {

    /**
     * Fails the offload of the ledgers in {@code failing}, holds the offload of the ledgers in {@code held} until
     * {@code release} completes, and records each deleteOffloaded call as "ledgerId/uuid".
     */
    static class RecordingOffloader extends OffloadPrefixTest.MockLedgerOffloader {
        final Set<Long> failing = ConcurrentHashMap.newKeySet();
        final Set<Long> held = ConcurrentHashMap.newKeySet();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        final Set<String> deleteCalls = ConcurrentHashMap.newKeySet();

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
            deleteCalls.add(ledgerId + "/" + uuid);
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
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        return ledger;
    }

    /**
     * A failed offload leaves an offload context with complete=false. The managed ledger info must report the ledger
     * as not offloaded, the same as the internal stats, and keep the UUID of the attempt.
     */
    @Test
    public void testFailedOffloadIsNotReportedAsOffloaded() throws Exception {
        RecordingOffloader offloader = new RecordingOffloader();
        ManagedLedgerImpl ledger = openWithThreeLedgers("failed_offload", config(offloader));
        long failedLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        long offloadedLedger = ledger.getLedgersInfoAsList().get(1).getLedgerId();
        offloader.failing.add(failedLedger);

        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
            fail("The offload of ledger " + failedLedger + " should fail");
        } catch (ManagedLedgerException expected) {
            // the offloader fails the first ledger
        }

        LedgerInfo failed = ledger.getLedgersInfo().get(failedLedger);
        assertTrue(failed.hasOffloadContext());
        assertFalse(failed.getOffloadContext().isComplete());
        String failedUuid = uuid(failed);

        ManagedLedgerInternalStats stats = ledger.getManagedLedgerInternalStats(false).get();
        assertFalse(statsFor(stats, failedLedger).offloaded, "internal stats: failed ledger");
        assertTrue(statsFor(stats, offloadedLedger).offloaded, "internal stats: offloaded ledger");

        ManagedLedgerInfo info = factory.getManagedLedgerInfo("failed_offload");
        assertTrue(infoFor(info, offloadedLedger).isOffloaded, "managed ledger info: offloaded ledger");
        assertEquals(infoFor(info, failedLedger).offloadedContextUuid, failedUuid,
                "managed ledger info keeps the UUID of the last attempt");
        assertFalse(infoFor(info, failedLedger).isOffloaded,
                "managed ledger info: ledger " + failedLedger + " whose offload failed");
    }

    /**
     * A running offload has an offload context with complete=false. The managed ledger info must report the ledger
     * as offloaded only after the offload completes.
     */
    @Test
    public void testRunningOffloadIsNotReportedAsOffloaded() throws Exception {
        RecordingOffloader offloader = new RecordingOffloader();
        ManagedLedgerImpl ledger = openWithThreeLedgers("running_offload", config(offloader));
        long runningLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        offloader.held.add(runningLedger);

        OffloadPrefixTest.OffloadCallbackPromise promise = new OffloadPrefixTest.OffloadCallbackPromise();
        ledger.asyncOffloadPrefix(ledger.getLastConfirmedEntry(), promise, null);
        Awaitility.await().until(() -> ledger.getLedgersInfo().get(runningLedger).hasOffloadContext());

        ManagedLedgerInfo.LedgerInfo whileRunning =
                infoFor(factory.getManagedLedgerInfo("running_offload"), runningLedger);
        assertNotNull(whileRunning.offloadedContextUuid);

        offloader.release.complete(null);
        promise.get(10, TimeUnit.SECONDS);
        assertTrue(infoFor(factory.getManagedLedgerInfo("running_offload"), runningLedger).isOffloaded,
                "managed ledger info: ledger " + runningLedger + " after its offload completed");
        assertFalse(whileRunning.isOffloaded,
                "managed ledger info: ledger " + runningLedger + " while its offload runs");
    }

    /**
     * Deleting a managed ledger that is not open goes through ManagedLedgerFactoryImpl#deleteManagedLedger, which
     * deletes the objects of the last offload attempt of each ledger, also of an attempt that failed.
     */
    @Test
    public void testDeleteCleansUpObjectsOfFailedOffloadAttempt() throws Exception {
        RecordingOffloader offloader = new RecordingOffloader();
        ManagedLedgerConfig config = config(offloader);
        ManagedLedgerImpl ledger = openWithThreeLedgers("delete_after_failed_offload", config);
        long failedLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        long offloadedLedger = ledger.getLedgersInfoAsList().get(1).getLedgerId();
        offloader.failing.add(failedLedger);
        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
            fail("The offload of ledger " + failedLedger + " should fail");
        } catch (ManagedLedgerException expected) {
            // the offloader fails the first ledger
        }
        String failedUuid = uuid(ledger.getLedgersInfo().get(failedLedger));
        String offloadedUuid = uuid(ledger.getLedgersInfo().get(offloadedLedger));
        ledger.close();

        factory.delete("delete_after_failed_offload", CompletableFuture.completedFuture(config));

        assertTrue(offloader.deleteCalls.contains(offloadedLedger + "/" + offloadedUuid),
                "objects of the completed offload are deleted: " + offloader.deleteCalls);
        assertTrue(offloader.deleteCalls.contains(failedLedger + "/" + failedUuid),
                "objects of the failed offload attempt are deleted: " + offloader.deleteCalls);
    }

    private static String uuid(LedgerInfo li) {
        return new UUID(li.getOffloadContext().getUidMsb(), li.getOffloadContext().getUidLsb()).toString();
    }

    private static ManagedLedgerInternalStats.LedgerInfo statsFor(ManagedLedgerInternalStats stats, long id) {
        return stats.ledgers.stream().filter(l -> l.ledgerId == id).findFirst().orElseThrow();
    }

    private static ManagedLedgerInfo.LedgerInfo infoFor(ManagedLedgerInfo info, long id) {
        return info.ledgers.stream().filter(l -> l.ledgerId == id).findFirst().orElseThrow();
    }
}
