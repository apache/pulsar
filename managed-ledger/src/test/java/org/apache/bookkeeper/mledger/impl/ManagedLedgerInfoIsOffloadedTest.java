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
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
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
}
