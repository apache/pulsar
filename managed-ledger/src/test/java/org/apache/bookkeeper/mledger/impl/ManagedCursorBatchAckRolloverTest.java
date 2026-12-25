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
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorBatchAckRolloverTest extends MockedBookKeeperTestCase {

    @DataProvider
    public Object[][] batchAckRolloverSeeds() {
        Object[][] cases = new Object[4][];
        for (int i = 0; i < 2; i++) {
            long seed = 0xBA0000L + i * 104729L;
            cases[2 * i] = new Object[] {seed, false};
            cases[2 * i + 1] = new Object[] {seed, true};
        }
        return cases;
    }

    private record Batch(Position position, int size, BitSet remaining) {
        Batch(Position position, int size) {
            this(position, size, new BitSet(size));
            remaining.set(0, size);
        }
    }

    private record Ack(Batch batch, int from, int to) {
        void apply(ManagedCursor cursor) throws Exception {
            // Send only this ACK's range. Older snapshots can still have bits set for earlier ACKs.
            BitSet snapshot = new BitSet(batch.size);
            snapshot.set(0, from);
            snapshot.set(to, batch.size);
            Position pos = batch.position;
            cursor.delete(AckSetStateUtil.createPositionWithAckSet(pos.getLedgerId(), pos.getEntryId(),
                    snapshot.toLongArray()));
            batch.remaining.clear(from, to);
        }
    }

    @Test(dataProvider = "batchAckRolloverSeeds", timeOut = 30000)
    public void testRandomizedBatchAckRollover(long seed, boolean persistAsLongArray) throws Exception {
        Random random = new Random(seed);
        List<Integer> sizes = new ArrayList<>(List.of(63, 64, 65, 127, 128, 129));
        Collections.shuffle(sizes, random);
        int capacity = 1 + (int) (seed % 3);
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(capacity)
                .setRetentionTime(-1, TimeUnit.HOURS).setRetentionSizeInMB(-1)
                .setPersistIndividualAckAsLongArray(persistAsLongArray)
                .setMaxUnackedRangesToPersistInMetadataStore(0);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        config.setMaxBatchDeletedIndexToPersist(sizes.size());
        String name = "tenant/ns/persistent/batch-rollover-" + seed + "-" + persistAsLongArray;
        List<Batch> batches = new ArrayList<>();
        List<Ack> updates = new ArrayList<>();
        int step = 0;
        ManagedLedger ledger = factory.open(name, config);
        try {
            ManagedCursor cursor = ledger.openCursor("sub");
            for (int size : sizes) {
                Batch batch = new Batch(ledger.addEntry(new byte[] {(byte) step}), size);
                batches.add(batch);
                Ack first = new Ack(batch, 0, 1);
                first.apply(cursor);
                step++;
                assertBatchState(cursor, batches);

                // Resend the first ACK among three disjoint ranges, leaving the highest index for last.
                int split = random.nextInt(2, size - 2);
                int next = random.nextInt(split + 1, size - 1);
                updates.add(first);
                updates.add(new Ack(batch, 1, split));
                updates.add(new Ack(batch, split, next));
                updates.add(new Ack(batch, next, size - 1));
            }
            Batch later = batches.get(capacity);
            assertThat(later.position.getLedgerId()).isGreaterThan(batches.getFirst().position.getLedgerId());
            Collections.shuffle(updates, random);
            // Persist one fully ACKed entry beyond a gap while the other batches still have pending bits.
            int gap = updates.size() / 2;
            updates.add(gap, new Ack(later, 1, later.size));
            int highBits = updates.size() - 1;
            List<Ack> completions = new ArrayList<>();
            for (Batch batch : batches) {
                completions.add(new Ack(batch, batch.size - 1, batch.size));
            }
            Collections.shuffle(completions, random);
            updates.addAll(completions);

            for (int i = 0; i < updates.size(); i++) {
                step++;
                updates.get(i).apply(cursor);
                assertBatchState(cursor, batches);
                if (i == gap || i == highBits || i == updates.size() - 1) {
                    ledger.close();
                    ledger = factory.open(name, config);
                    cursor = ledger.openCursor("sub");
                    assertBatchState(cursor, batches);
                    // Read directly after recovery so rewinding cannot hide a misplaced read position.
                    List<Entry> entries = cursor.readEntries(batches.size());
                    try {
                        assertThat(entries).extracting(Entry::getPosition).isEqualTo(batches.stream()
                                .filter(batch -> !batch.remaining.isEmpty()).map(Batch::position).toList());
                    } finally {
                        entries.forEach(Entry::release);
                    }
                }
            }
        } catch (Exception | AssertionError error) {
            throw new AssertionError("seed=" + seed + ", longArray=" + persistAsLongArray + ", step=" + step, error);
        } finally {
            ledger.close();
        }
    }

    private static void assertBatchState(ManagedCursor cursor, List<Batch> batches) {
        int outstanding = 0;
        for (Batch batch : batches) {
            boolean deleted = batch.remaining.isEmpty();
            assertThat(cursor.isMessageDeleted(batch.position)).as("deleted at %s", batch.position).isEqualTo(deleted);
            long[] actual = cursor.getBatchPositionAckSet(batch.position);
            if (deleted) {
                assertThat(actual).as("completed batch at %s", batch.position).isNull();
            } else {
                outstanding++;
                assertThat(actual).as("remaining indexes at %s", batch.position)
                        .containsExactly(batch.remaining.toLongArray());
            }
        }
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).isEqualTo(outstanding);
        // A ledger tail and entry -1 of its successor cover the same prefix.
        Position markDelete = cursor.getMarkDeletedPosition();
        long covered = batches.stream().filter(batch -> batch.position.compareTo(markDelete) <= 0).count();
        assertThat(covered).as("mark-delete %s", markDelete)
                .isEqualTo(batches.stream().takeWhile(batch -> batch.remaining.isEmpty()).count());
    }
}
