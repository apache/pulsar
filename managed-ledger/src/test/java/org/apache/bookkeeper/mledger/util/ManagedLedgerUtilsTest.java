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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.LedgerNotExistException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.Test;

public class ManagedLedgerUtilsTest extends MockedBookKeeperTestCase {

    private static final int ENTRIES_PER_LEDGER = 3;

    @Test(timeOut = 20000)
    public void testReadFirstEntryTimestampAfter() throws Exception {
        ManagedLedger ledger = openLedger(true);
        Position beforeFirst = ledger.getLastConfirmedEntry();
        List<Position> positions = addEntriesWithIndexAsTimestamp(ledger, 5);

        assertThat(readFirstEntryTimestampAfter(ledger, beforeFirst)).hasValue(0);
        assertThat(readFirstEntryTimestampAfter(ledger, positions.get(0))).hasValue(1);
        assertThat(readFirstEntryTimestampAfter(ledger, positions.get(2))).as("in the next ledger").hasValue(3);
        assertThat(readFirstEntryTimestampAfter(ledger, positions.get(4))).as("after the last entry").isEmpty();
    }

    @Test(timeOut = 20000)
    public void testReadFirstEntryTimestampAfterSkipsLostLedgers() throws Exception {
        ManagedLedger ledger = openLedger(true);
        List<Position> positions = addEntriesWithIndexAsTimestamp(ledger, 8);
        bkc.deleteLedger(positions.get(0).getLedgerId());
        bkc.deleteLedger(positions.get(3).getLedgerId());

        assertThat(readFirstEntryTimestampAfter(ledger, positions.get(0))).hasValue(6);
    }

    @Test(timeOut = 20000)
    public void testReadFirstEntryTimestampAfterSkipsOnlyLostEntries() throws Exception {
        ManagedLedger ledger = openLedger(true);
        List<Position> positions = addEntriesWithIndexAsTimestamp(ledger, 8);
        failReads(List.of(positions.get(1), positions.get(5), positions.get(6)),
                BKException.Code.NoSuchEntryException);

        assertThat(readFirstEntryTimestampAfter(ledger, positions.get(0))).hasValue(2);
        assertThat(readFirstEntryTimestampAfter(ledger, positions.get(4))).as("in the next ledger").hasValue(7);
    }

    @Test(timeOut = 20000)
    public void testReadFirstEntryTimestampAfterWhenAllEntriesAreLost() throws Exception {
        ManagedLedger ledger = openLedger(true);
        List<Position> positions = addEntriesWithIndexAsTimestamp(ledger, 5);

        failReads(positions, BKException.Code.NoSuchEntryException);
        assertThat(readFirstEntryTimestampAfter(ledger, positions.get(0))).isEmpty();

        // also when it's the current ledger that is lost
        failReads(positions, BKException.Code.NoSuchLedgerExistsException);
        assertThat(readFirstEntryTimestampAfter(ledger, positions.get(0))).isEmpty();
    }

    @Test(timeOut = 20000)
    public void testReadFirstEntryTimestampAfterReportsLostData() throws Exception {
        ManagedLedger ledger = openLedger(true);
        List<Position> positions = addEntriesWithIndexAsTimestamp(ledger, 8);
        long secondLedgerId = positions.get(3).getLedgerId();
        long thirdLedgerId = positions.get(6).getLedgerId();

        failReads(positions, BKException.Code.NoSuchEntryException);
        List<Position> lost = new ArrayList<>();
        assertThat(ManagedLedgerUtils.readFirstEntryTimestampAfter(ledger, positions.get(0), lost::add).get())
                .isEmpty();
        assertThat(lost).as("lost entries").containsExactlyElementsOf(positions.subList(1, 8));

        failReads(positions, BKException.Code.NoSuchLedgerExistsException);
        lost.clear();
        assertThat(ManagedLedgerUtils.readFirstEntryTimestampAfter(ledger, positions.get(0), lost::add).get())
                .isEmpty();
        assertThat(lost).as("the ends of the lost ledgers").containsExactly(
                PositionFactory.create(secondLedgerId, -1), PositionFactory.create(thirdLedgerId, -1),
                positions.get(7));
    }

    @Test(timeOut = 20000)
    public void testReadFirstEntryTimestampAfterFailsOnLostDataWithoutAutoSkip() throws Exception {
        ManagedLedger ledger = openLedger(false);
        List<Position> positions = addEntriesWithIndexAsTimestamp(ledger, 5);

        failReads(List.of(positions.get(1)), BKException.Code.NoSuchEntryException);
        assertThatThrownBy(() -> readFirstEntryTimestampAfter(ledger, positions.get(0)))
                .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(NonRecoverableLedgerException.class);

        failReads(List.of(positions.get(3)), BKException.Code.NoSuchLedgerExistsException);
        assertThatThrownBy(() -> readFirstEntryTimestampAfter(ledger, positions.get(2)))
                .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(LedgerNotExistException.class);
    }

    @Test(timeOut = 20000)
    public void testReadFirstEntryTimestampAfterFailsOnRecoverableError() throws Exception {
        ManagedLedger ledger = openLedger(true);
        List<Position> positions = addEntriesWithIndexAsTimestamp(ledger, 5);
        // the entry may be readable later: it must not be skipped
        failReads(List.of(positions.get(1)), BKException.Code.BookieHandleNotAvailableException);

        assertThatThrownBy(() -> readFirstEntryTimestampAfter(ledger, positions.get(0)))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ManagedLedgerException.class)
                .cause().isNotInstanceOf(NonRecoverableLedgerException.class);
    }

    private ManagedLedger openLedger(boolean autoSkipNonRecoverableData) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(ENTRIES_PER_LEDGER);
        config.setAutoSkipNonRecoverableData(autoSkipNonRecoverableData);
        ManagedLedger ledger = factory.open("read_first_entry_timestamp", config);
        // Keeps the ledgers from being trimmed. It's inactive, so that the added entries aren't cached and are read
        // from storage.
        ledger.openCursor("c1").setInactive();
        return ledger;
    }

    private static OptionalLong readFirstEntryTimestampAfter(ManagedLedger ledger, Position position)
            throws Exception {
        return ManagedLedgerUtils.readFirstEntryTimestampAfter(ledger, position).get();
    }

    private static List<Position> addEntriesWithIndexAsTimestamp(ManagedLedger ledger, int count) throws Exception {
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            MessageMetadata metadata = new MessageMetadata()
                    .setProducerName("producer")
                    .setSequenceId(i)
                    .setPublishTime(i);
            ByteBuf message = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata,
                    Unpooled.EMPTY_BUFFER);
            byte[] data = new byte[message.readableBytes()];
            message.readBytes(data);
            message.release();
            positions.add(ledger.addEntry(data));
        }
        // entry i is in the ledger with index i / ENTRIES_PER_LEDGER
        assertThat(positions.stream().map(Position::getLedgerId).distinct())
                .hasSize((count + ENTRIES_PER_LEDGER - 1) / ENTRIES_PER_LEDGER);
        return positions;
    }

    private void failReads(Collection<Position> positions, int bkErrorCode) {
        Set<Position> failing = new HashSet<>(positions);
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            if (failing.contains(PositionFactory.create(ledgerId, firstEntry))) {
                entries.close();
                return CompletableFuture.failedFuture(BKException.create(bkErrorCode));
            }
            return CompletableFuture.completedFuture(entries);
        });
    }
}
