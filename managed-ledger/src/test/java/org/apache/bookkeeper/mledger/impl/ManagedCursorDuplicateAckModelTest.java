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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorDuplicateAckModelTest extends MockedBookKeeperTestCase {

    @DataProvider
    public Object[][] forkCases() {
        return new Object[][] {
                {0x5EEDL, false}, {0x5EEDL, true}, {0xC0FFEE42L, false}, {0xC0FFEE42L, true},
                {0xBAD5EEDL, false}, {0xBAD5EEDL, true}
        };
    }

    @Test(dataProvider = "forkCases", timeOut = 30000)
    public void duplicateCopiesSparseAckStateAndEvolvesIndependently(long seed, boolean copyFirst) throws Exception {
        Random random = new Random(seed);
        int ledgerSize = random.nextInt(4, 8);
        int entryCount = random.nextInt(25, 37);
        int sharedBatch = entryCount - 2;
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(ledgerSize)
                .setRetentionTime(-1, TimeUnit.MILLISECONDS).setRetentionSizeInMB(-1).setThrottleMarkDelete(0)
                .setMaxUnackedRangesToPersistInMetadataStore(100);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        String name = "duplicate-sparse-ack-" + seed + "-" + copyFirst;
        List<Position> positions = new ArrayList<>(entryCount);
        List<String> history = new ArrayList<>();
        ManagedLedger ledger = factory.open(name, config);
        try {
            ManagedCursor source = ledger.openCursor("sub");
            boolean[][] sourceAcks = new boolean[entryCount][];
            int[] widths = {63, 64, 65, 129};
            for (int i = 0; i < entryCount; i++) {
                positions.add(ledger.addEntry(new byte[] {(byte) i}));
                sourceAcks[i] = new boolean[i == sharedBatch ? 65 : widths[random.nextInt(widths.length)]];
            }
            assertThat(positions.get(ledgerSize - 1).getLedgerId())
                    .isNotEqualTo(positions.get(ledgerSize).getLedgerId());
            source.markDelete(positions.get(0));
            Arrays.fill(sourceAcks[0], true);
            for (int i = 2; i < entryCount; i++) {
                if (i == sharedBatch) {
                    acknowledgeIndex(source, positions.get(i), sourceAcks[i], 0);
                } else if (i == ledgerSize - 1 || i == ledgerSize || random.nextInt(4) == 0) {
                    acknowledgeEntry(source, positions.get(i), sourceAcks[i]);
                } else if (random.nextBoolean()) {
                    acknowledgeIndex(source, positions.get(i), sourceAcks[i], random.nextInt(sourceAcks[i].length));
                }
            }

            List<Integer> initialReadable = readableEntries(sourceAcks);
            int sourceReadCount = Math.min(random.nextInt(2, 6), initialReadable.size() - 1);
            readExpected(source, positions, initialReadable.subList(0, sourceReadCount), random);
            Position sourceHead = source.getReadPosition();
            ManagedCursor copy = source.duplicateNonDurableCursor("copy");
            boolean[][] copyAcks = Arrays.stream(sourceAcks).map(boolean[]::clone).toArray(boolean[][]::new);
            try {
                assertThat(copy.isDurable()).isFalse();
                assertAckState(source, positions, sourceAcks);
                assertAckState(copy, positions, copyAcks);
                readExpected(copy, positions, initialReadable.subList(0, 1), random);
                assertThat(source.getReadPosition()).as("copy reads preserve source head").isEqualTo(sourceHead);
                readExpected(source, positions, initialReadable.subList(sourceReadCount, sourceReadCount + 1), random);

                // Both change a different bit in the same previously partial batch, then advance different ACK ranges.
                // Reverse the first writer across rows, so sharing in either direction is observable immediately.
                for (int turn = 0; turn < 24; turn++) {
                    boolean onCopy = (turn % 2 == 0) == copyFirst;
                    ManagedCursor cursor = onCopy ? copy : source;
                    boolean[][] acks = onCopy ? copyAcks : sourceAcks;
                    int index = switch (turn) {
                        case 0, 1 -> sharedBatch;
                        case 2 -> 1;
                        case 3 -> entryCount - 1;
                        default -> random.nextInt(1, entryCount);
                    };
                    int bit = turn < 2 ? (onCopy ? 64 : 63) : random.nextInt(acks[index].length);
                    boolean whole = turn == 2 || turn == 3 || turn > 3 && random.nextInt(4) == 0;
                    history.add(cursor.getName() + " entry=" + index + " " + (whole ? "whole" : "bit=" + bit));
                    if (whole) {
                        acknowledgeEntry(cursor, positions.get(index), acks[index]);
                    } else if (!acks[index][bit]) {
                        acknowledgeIndex(cursor, positions.get(index), acks[index], bit);
                    }
                    assertAckState(source, positions, sourceAcks);
                    assertAckState(copy, positions, copyAcks);
                }
                Position sourceAfterAcks = source.getReadPosition();
                copy.rewind();
                readAllExpected(copy, positions, copyAcks, random);
                assertThat(source.getReadPosition()).as("copy rewind and drain preserve source head")
                        .isEqualTo(sourceAfterAcks);
            } finally {
                copy.close();
            }
            source.rewind();
            readAllExpected(source, positions, sourceAcks, random);
            ledger.close();
            ledger = factory.open(name, config);
            ManagedCursor recovered = ledger.openCursor("sub");
            assertAckState(recovered, positions, sourceAcks);
            readAllExpected(recovered, positions, sourceAcks, random);
        } catch (Exception | AssertionError failure) {
            throw new AssertionError("seed=" + seed + ", copyFirst=" + copyFirst + ", ledgerSize=" + ledgerSize
                    + ", history=" + history, failure);
        } finally {
            ledger.close();
        }
    }

    private static void acknowledgeEntry(ManagedCursor cursor, Position position, boolean[] acks)
            throws ManagedLedgerException, InterruptedException {
        cursor.delete(position);
        Arrays.fill(acks, true);
    }

    private static void acknowledgeIndex(ManagedCursor cursor, Position position, boolean[] acks, int bit)
            throws ManagedLedgerException, InterruptedException {
        BitSet wireMask = new BitSet();
        wireMask.set(0, acks.length);
        wireMask.clear(bit);
        cursor.delete(AckSetStateUtil.createPositionWithAckSet(position.getLedgerId(), position.getEntryId(),
                wireMask.toLongArray()));
        acks[bit] = true;
    }

    private static List<Integer> readableEntries(boolean[][] acks) {
        return IntStream.range(0, acks.length)
                .filter(i -> IntStream.range(0, acks[i].length).anyMatch(bit -> !acks[i][bit])).boxed().toList();
    }

    private static void assertAckState(ManagedCursor cursor, List<Position> positions, boolean[][] acks) {
        List<Integer> readable = readableEntries(acks);
        int prefix = readable.isEmpty() ? acks.length : readable.get(0);
        Position mark = cursor.getMarkDeletedPosition();
        assertThat(positions.stream().filter(p -> p.compareTo(mark) <= 0).count()).as("%s mark-delete", cursor)
                .isEqualTo(prefix);
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).as("%s precise backlog", cursor)
                .isEqualTo(readable.size());
        for (int i = 0; i < acks.length; i++) {
            boolean[] batch = acks[i];
            int[] pending = IntStream.range(0, batch.length).filter(bit -> !batch[bit]).toArray();
            Position position = positions.get(i);
            assertThat(cursor.isMessageDeleted(position)).as("%s deletion at %s", cursor, position)
                    .isEqualTo(pending.length == 0);
            if (pending.length != 0) {
                long[] mask = cursor.getBatchPositionAckSet(position);
                if (pending.length == batch.length) {
                    assertThat(mask).as("%s untouched batch %s", cursor, position).isNull();
                } else {
                    assertThat(mask).as("%s partial batch %s", cursor, position).isNotNull();
                    assertThat(BitSet.valueOf(mask).stream().toArray()).as("%s pending indices at %s", cursor, position)
                            .containsExactly(pending);
                }
            }
        }
    }

    private static void readAllExpected(ManagedCursor cursor, List<Position> positions, boolean[][] acks,
                                        Random random) throws ManagedLedgerException, InterruptedException {
        readExpected(cursor, positions, readableEntries(acks), random);
        List<Entry> last = cursor.readEntries(1);
        try {
            assertThat(last).as("%s exhausted", cursor).isEmpty();
        } finally {
            last.forEach(Entry::release);
        }
    }

    private static void readExpected(ManagedCursor cursor, List<Position> positions, List<Integer> expected,
                                     Random random) throws ManagedLedgerException, InterruptedException {
        int seen = 0;
        while (seen < expected.size()) {
            int limit = Math.min(random.nextInt(1, 6), expected.size() - seen);
            List<Entry> batch = cursor.readEntries(limit);
            try {
                assertThat(batch).as("%s reads before logical end", cursor).hasSizeBetween(1, limit);
                for (Entry entry : batch) {
                    int index = expected.get(seen++);
                    assertThat(entry.getPosition()).as("%s entry %s", cursor, index).isEqualTo(positions.get(index));
                    assertThat(entry.getData()).containsExactly((byte) index);
                }
            } finally {
                batch.forEach(Entry::release);
            }
        }
    }
}
