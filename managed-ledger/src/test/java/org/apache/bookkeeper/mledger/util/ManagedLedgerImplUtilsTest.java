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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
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

    @Test(timeOut = 20000)
    public void testGetLastValidPositionSkipsLostEntries() throws Exception {
        ManagedLedgerImpl ledger = openLedger("testGetLastValidPositionSkipsLostEntries", true);
        List<Position> positions = addEntries(ledger, 4);
        failReadsFrom(positions.get(2), BKException.Code.NoSuchEntryException);

        assertThat(getLastValidPosition(ledger, positions.get(3)).get()).isEqualTo(positions.get(1));
    }

    @Test(timeOut = 20000)
    public void testGetLastValidPositionKeepsReadableEntryThatJoinedFailedRangeRead() throws Exception {
        ManagedLedgerImpl ledger = openLedger("testGetLastValidPositionJoinsFailedRangeRead", true);
        ManagedCursor cursor = ledger.openCursor("c1");
        cursor.setInactive(); // disable caching when adding entries, so that the reads go to storage
        List<Position> positions = addEntries(ledger, 3);
        // Hold the range read of the cursor. It fails because the first entry is lost, the others can be read.
        CompletableFuture<Void> rangeReadStarted = new CompletableFuture<>();
        CompletableFuture<Void> failRangeRead = new CompletableFuture<>();
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            if (firstEntry > 0) {
                return FutureUtils.value(entries);
            }
            entries.close();
            rangeReadStarted.complete(null);
            return failRangeRead.thenCompose(__ ->
                    FutureUtils.exception(BKException.create(BKException.Code.NoSuchEntryException)));
        });
        CompletableFuture<List<Position>> cursorRead = new CompletableFuture<>();
        cursor.asyncReadEntries(positions.size(), new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                List<Position> readPositions = entries.stream().map(Entry::getPosition).toList();
                entries.forEach(Entry::release);
                cursorRead.complete(readPositions);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                cursorRead.completeExceptionally(exception);
            }
        }, null, PositionFactory.LATEST);
        rangeReadStarted.get();

        // The read of the last entry joins the pending range read
        CompletableFuture<Position> lastValidPosition = getLastValidPosition(ledger, positions.get(2));
        failRangeRead.complete(null);

        assertThat(lastValidPosition.get()).isEqualTo(positions.get(2));
        assertThat(cursorRead.get()).containsExactly(positions.get(1), positions.get(2));
    }

    @Test(timeOut = 20000)
    public void testGetLastValidPositionFailsOnLostEntryWithoutAutoSkip() throws Exception {
        ManagedLedgerImpl ledger = openLedger("testGetLastValidPositionFailsWithoutAutoSkip", false);
        List<Position> positions = addEntries(ledger, 4);
        failReadsFrom(positions.get(2), BKException.Code.NoSuchEntryException);

        assertThatThrownBy(() -> getLastValidPosition(ledger, positions.get(3)).get())
                .hasCauseInstanceOf(NonRecoverableLedgerException.class);
    }

    @Test(timeOut = 20000)
    public void testGetLastValidPositionFailsOnRecoverableErrorWithAutoSkip() throws Exception {
        ManagedLedgerImpl ledger = openLedger("testGetLastValidPositionFailsOnRecoverableError", true);
        List<Position> positions = addEntries(ledger, 4);
        failReadsFrom(positions.get(2), BKException.Code.BookieHandleNotAvailableException);

        assertThatThrownBy(() -> getLastValidPosition(ledger, positions.get(3)).get()).cause()
                .isInstanceOf(ManagedLedgerException.class)
                .isNotInstanceOf(NonRecoverableLedgerException.class);
    }

    private ManagedLedgerImpl openLedger(String name, boolean autoSkipNonRecoverableData) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setAutoSkipNonRecoverableData(autoSkipNonRecoverableData);
        return (ManagedLedgerImpl) factory.open(name, config);
    }

    private static List<Position> addEntries(ManagedLedger ledger, int count) throws Exception {
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(UTF_8)));
        }
        return positions;
    }

    private static CompletableFuture<Position> getLastValidPosition(ManagedLedgerImpl ledger, Position startPosition) {
        return ManagedLedgerImplUtils.asyncGetLastValidPosition(ledger, entry -> true, startPosition);
    }

    private void failReadsFrom(Position firstFailed, int bkErrorCode) {
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            if (ledgerId != firstFailed.getLedgerId() || lastEntry < firstFailed.getEntryId()) {
                return FutureUtils.value(entries);
            }
            entries.close();
            return FutureUtils.exception(BKException.create(bkErrorCode));
        });
    }

}
