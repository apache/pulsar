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
package org.apache.bookkeeper.mledger.util;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.fail;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.Test;

@CustomLog
public class ManagedLedgerImplUtilsTest extends MockedBookKeeperTestCase {

    @Test
    public void testGetLastValidPosition() throws Exception {
        final int maxEntriesPerLedger = 5;

        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setMaxEntriesPerLedger(maxEntriesPerLedger);
        managedLedgerConfig.setRetentionSizeInMB(10);
        managedLedgerConfig.setRetentionTime(5, TimeUnit.MINUTES);
        ManagedLedger ledger = factory.open("testReverseFindPositionOneByOne", managedLedgerConfig);

        String matchEntry = "match-entry";
        String noMatchEntry = "nomatch-entry";
        Predicate<Entry> predicate = entry -> {
            String entryValue = entry.getDataBuffer().toString(UTF_8);
            return matchEntry.equals(entryValue);
        };

        // New ledger will return the last position, regardless of whether the conditions are met or not.
        Position position = ManagedLedgerImplUtils.asyncGetLastValidPosition((ManagedLedgerImpl) ledger,
                predicate, ledger.getLastConfirmedEntry()).get();
        assertEquals(ledger.getLastConfirmedEntry(), position);

        for (int i = 0; i < maxEntriesPerLedger - 1; i++) {
            ledger.addEntry(matchEntry.getBytes(StandardCharsets.UTF_8));
        }
        Position lastMatchPosition = ledger.addEntry(matchEntry.getBytes(StandardCharsets.UTF_8));
        for (int i = 0; i < maxEntriesPerLedger; i++) {
            ledger.addEntry(noMatchEntry.getBytes(StandardCharsets.UTF_8));
        }

        // Returns last position of entry is "match-entry"
        position = ManagedLedgerImplUtils.asyncGetLastValidPosition((ManagedLedgerImpl) ledger,
                predicate, ledger.getLastConfirmedEntry()).get();
        assertEquals(position, lastMatchPosition);

        ledger.close();
    }

    @Test(timeOut = 60_000)
    public void testGetLastValidPositionWithManyInlineCachedEntries() throws Exception {
        final int entryCount = 1_000;
        final String matchEntry = "match-entry";
        final byte[] noMatchEntry = "nomatch-entry".getBytes(UTF_8);

        long previousEvictionThreshold = factory.getCacheEvictionTimeThreshold();
        factory.updateCacheEvictionTimeThreshold(TimeUnit.HOURS.toNanos(1));
        try {
            ManagedLedgerConfig managedLedgerConfig = defaultConfig();
            managedLedgerConfig.setMaxEntriesPerLedger(entryCount + 1);
            managedLedgerConfig.setRetentionSizeInMB(10);
            managedLedgerConfig.setRetentionTime(5, TimeUnit.MINUTES);
            ManagedLedger ledger = factory.open("testGetLastValidPositionWithManyInlineCachedEntries",
                    managedLedgerConfig);
            // Added entries are cached only while the ledger has an active cursor.
            ledger.openCursor("test-cursor");

            Position expectedPosition = ledger.addEntry(matchEntry.getBytes(UTF_8));
            for (int i = 1; i < entryCount; i++) {
                ledger.addEntry(noMatchEntry);
            }

            // Reads are served from the entry cache and complete inline, so the reverse search must not recurse
            // once per skipped entry.
            Predicate<Entry> predicate = entry -> matchEntry.equals(entry.getDataBuffer().toString(UTF_8));
            Position position = ManagedLedgerImplUtils.asyncGetLastValidPosition((ManagedLedgerImpl) ledger,
                    predicate, ledger.getLastConfirmedEntry()).get();
            assertEquals(position, expectedPosition);

            ledger.close();
        } finally {
            factory.updateCacheEvictionTimeThreshold(previousEvictionThreshold);
        }
    }

    @Test
    public void testGetLastValidPositionCompletesExceptionallyWhenInlineReadFails() throws Exception {
        ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        Position position = PositionFactory.create(1, 0);
        ManagedLedgerException failure = new ManagedLedgerException("read failed");
        when(ledger.isValidPosition(position)).thenReturn(true);
        doAnswer(invocation -> {
            AsyncCallbacks.ReadEntryCallback callback = invocation.getArgument(1);
            callback.readEntryFailed(failure, invocation.getArgument(2));
            return null;
        }).when(ledger).asyncReadEntry(eq(position), any(AsyncCallbacks.ReadEntryCallback.class), any());

        CompletableFuture<Position> future = ManagedLedgerImplUtils.asyncGetLastValidPosition(ledger, entry -> true,
                position);
        try {
            future.get();
            fail("Expected the read failure to complete the future exceptionally");
        } catch (ExecutionException e) {
            assertSame(e.getCause(), failure);
        }
    }

}
