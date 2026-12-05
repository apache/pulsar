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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.BatchedEntryDeletionIndexInfo;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.MessageRange;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorBatchAckModelTest extends MockedBookKeeperTestCase {

    private static final String CURSOR_NAME = "sub";
    private static final int[] BATCH_SIZES = {5, 64, 65, 130};
    private static final List<Integer> WORD_BOUNDARY_WIDTHS = List.of(1, 63, 64, 65, 127, 128, 129);

    @DataProvider
    public Object[][] recoveryCases() {
        return new Object[][] {{true, 0x5EEDL}, {false, 0x5EEDL}, {true, 0xC0FFEE42L}, {false, 0xC0FFEE42L}};
    }

    @Test(dataProvider = "recoveryCases", timeOut = 30000)
    public void batchAcknowledgementsSurviveReopen(boolean metadataStore, long seed) throws Exception {
        ManagedLedgerConfig config = persistenceConfig(metadataStore);
        String name = "batch-ack-model-" + metadataStore + "-" + Long.toHexString(seed);
        Random random = new Random(seed);
        List<Batch> batches = new ArrayList<>();
        List<String> history = new ArrayList<>();
        ManagedLedger ledger = factory.open(name, config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
            for (int phase = 0; phase < 3; phase++) {
                int start = batches.size();
                for (int size : BATCH_SIZES) {
                    append(ledger, batches, history, size);
                }

                // Two nonempty snapshots complete the 65-item batch, while the 130-item batch stays partial.
                acknowledge(cursor, batches, history, new Ack(Kind.INDIVIDUAL, start + 2, List.of(63, 64)));
                acknowledge(cursor, batches, history, new Ack(Kind.CUMULATIVE, start + 2, indicesBefore(63)));
                assertThat(cursor.getBatchPositionAckSet(batches.get(start + 2).position()))
                        .as("the completed batch has no pending mask").isNull();
                Ack acrossWords = new Ack(Kind.INDIVIDUAL, start + 3, List.of(0, 63, 64, 127, 128));
                acknowledge(cursor, batches, history, acrossWords);
                acknowledge(cursor, batches, history, acrossWords);

                history.add("reopen");
                ledger.close();
                assertPersistedCheckpoint(name, metadataStore, batches);
                ledger = factory.open(name, config);
                ManagedCursorImpl recovered = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
                assertThat(recovered).isNotSameAs(cursor);
                assertState(recovered, batches);
                cursor = recovered;

                // Continue from the recovered snapshot with an overlapping ACK containing stale pending bits.
                acknowledge(cursor, batches, history, new Ack(Kind.INDIVIDUAL, start + 3, List.of(64, 65, 129)));
                acknowledge(cursor, batches, history, new Ack(Kind.WHOLE, start + 3, List.of()));
                assertThat(cursor.getBatchPositionAckSet(batches.get(start + 3).position()))
                        .as("whole-entry ACK clears the previous partial mask").isNull();
                for (int step = 0; step < 16; step++) {
                    if (random.nextInt(5) == 0 || firstPendingBatch(batches) == batches.size()) {
                        append(ledger, batches, history, BATCH_SIZES[random.nextInt(BATCH_SIZES.length)]);
                        assertState(cursor, batches);
                    } else {
                        acknowledge(cursor, batches, history, generateAck(random, batches));
                    }
                }
            }
        } catch (Exception | AssertionError failure) {
            throw new AssertionError("seed=0x" + Long.toHexString(seed) + ", metadataStore=" + metadataStore
                    + ", operations=" + history, failure);
        } finally {
            ledger.close();
        }
    }

    @Test(dataProvider = "recoveryCases", timeOut = 30000)
    public void varyingBatchWidthsAndAckDensitiesSurviveEveryCheckpoint(boolean metadataStore, long seed)
            throws Exception {
        ManagedLedgerConfig config = persistenceConfig(metadataStore);
        String name = "batch-ack-word-boundaries-" + metadataStore + "-" + Long.toHexString(seed);
        Random random = new Random(seed);
        List<Integer> widths = new ArrayList<>(WORD_BOUNDARY_WIDTHS);
        widths.add(random.nextInt(130, 193));
        Collections.shuffle(widths, random);
        List<Batch> batches = new ArrayList<>();
        List<String> history = new ArrayList<>();
        Checkpoint[] checkpoints = Checkpoint.values();
        int firstBatch = checkpoints.length;
        // Leave at least two batches on both sides, so the single-index batch cannot be the only member of a side.
        int denseSplit = firstBatch + random.nextInt(2, widths.size() - 1);
        ManagedLedger ledger = factory.open(name, config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
            for (int index = 0; index < firstBatch; index++) {
                append(ledger, batches, history, 1);
            }
            for (int width : widths) {
                append(ledger, batches, history, width);
            }

            for (Checkpoint checkpoint : checkpoints) {
                history.add(checkpoint.name());
                // Persist a cumulative marker to make both close backends available after recovery.
                // The remaining prefix entries keep the individual ACKs independent until the final checkpoint.
                acknowledge(cursor, batches, history, new Ack(Kind.CUMULATIVE, checkpoint.ordinal(), List.of(0)));
                int start = checkpoint == Checkpoint.DENSE ? denseSplit : firstBatch;
                int end = checkpoint == Checkpoint.DENSE_PREFIX ? denseSplit : batches.size();
                for (int batchIndex = start; batchIndex < end; batchIndex++) {
                    boolean[] model = batches.get(batchIndex).acknowledged();
                    switch (checkpoint) {
                        case SPARSE -> acknowledgeSparsely(cursor, batches, history, batchIndex, model.length, random);
                        case DENSE_PREFIX, DENSE -> acknowledgeDensely(cursor, batches, history, batchIndex, model,
                                random);
                        case HIGHEST_BITS_ACKED -> acknowledgeHighestBits(cursor, batches, history, batchIndex,
                                model.length, random);
                    }
                }
                assertWordBoundaries(cursor, batches, firstBatch, denseSplit, checkpoint);
                ledger.close();
                assertPersistedCheckpoint(name, metadataStore, batches);
                ledger = factory.open(name, config);
                ManagedCursorImpl recovered = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
                assertThat(recovered).isNotSameAs(cursor);
                assertState(recovered, batches);
                assertWordBoundaries(recovered, batches, firstBatch, denseSplit, checkpoint);
                cursor = recovered;
            }
        } catch (Exception | AssertionError failure) {
            List<String> recent = history.subList(Math.max(0, history.size() - 12), history.size());
            throw new AssertionError("seed=0x" + Long.toHexString(seed) + ", metadataStore=" + metadataStore
                    + ", widths=" + widths + ", dense prefix=" + (denseSplit - firstBatch)
                    + ", recent operations=" + recent, failure);
        } finally {
            ledger.close();
        }
    }

    @Test(dataProvider = "recoveryCases", timeOut = 30000)
    public void individualAckListsAreIndependentOfGroupingAndOrder(boolean useMetadataStore, long seed)
            throws Exception {
        ManagedLedgerConfig config = persistenceConfig(useMetadataStore);
        String name = "batch-ack-grouping-" + useMetadataStore + "-" + seed;
        Random random = new Random(seed);
        List<Batch> batches = new ArrayList<>();
        List<Batch> groupedBatches = new ArrayList<>();
        List<String> history = new ArrayList<>();
        ManagedLedger ledger = factory.open(name, config);
        try {
            ManagedCursorImpl single = (ManagedCursorImpl) ledger.openCursor("single");
            ManagedCursorImpl grouped = (ManagedCursorImpl) ledger.openCursor("grouped");
            for (int wave = 0; wave < 3; wave++) {
                int start = batches.size();
                for (int index = 0; index < 10; index++) {
                    int width = random.nextInt(65, 150);
                    append(ledger, batches, history, width);
                    groupedBatches.add(new Batch(batches.get(start + index).position(), new boolean[width]));
                }
                List<Ack> acks = new ArrayList<>();
                // Fill the holes left by the previous checkpoint and cross a data ledger boundary.
                for (int index = firstPendingBatch(batches); index < start + 4; index++) {
                    acks.add(new Ack(Kind.WHOLE, index, List.of()));
                }
                assertThat(batches.get(start).position().getLedgerId())
                        .isNotEqualTo(batches.get(start + 3).position().getLedgerId());
                int split = start + 4;
                for (int first = 0; first < 2; first++) {
                    acks.add(new Ack(Kind.INDIVIDUAL, split,
                            IntStream.iterate(first, bit -> bit < batches.get(split).acknowledged().length,
                                    bit -> bit + 2).boxed().toList()));
                }
                for (int index = start + 5; index < batches.size(); index++) {
                    int width = batches.get(index).acknowledged().length;
                    Ack sparse = new Ack(Kind.INDIVIDUAL, index, List.of(0, 63, 64));
                    acks.add(sparse);
                    acks.add(sparse);
                    acks.add(new Ack(Kind.INDIVIDUAL, index, List.of(64, random.nextInt(1, 63), width - 1)));
                    if (index == start + 6 || index == start + 8) {
                        acks.add(new Ack(Kind.WHOLE, index, List.of()));
                    }
                }
                Collections.shuffle(acks, random);
                deleteGroup(single, batches, acks);
                Collections.shuffle(acks, random);
                int offset = 0;
                while (offset < acks.size()) {
                    int end = Math.min(acks.size(), offset + (offset == 0 ? 1 : random.nextInt(2, 7)));
                    history.add("wave " + wave + " grouped offsets [" + offset + ", " + end + ")");
                    deleteGroup(grouped, groupedBatches, acks.subList(offset, end));
                    offset = end;
                }
                assertState(grouped, batches);
                ledger.close();
                ledger = factory.open(name, config);
                single = (ManagedCursorImpl) ledger.openCursor("single");
                grouped = (ManagedCursorImpl) ledger.openCursor("grouped");
                assertState(single, batches);
                assertState(grouped, batches);
                assertRecoveredReads(single, batches);
                assertRecoveredReads(grouped, batches);
            }
        } catch (Exception | AssertionError failure) {
            throw new AssertionError("seed=" + seed + ", metadataStore=" + useMetadataStore + ", history=" + history,
                    failure);
        } finally {
            ledger.close();
        }
    }

    @Test(timeOut = 30000)
    public void fillingLastTwoBatchHolesAdvancesAcrossLedgerBoundary() throws Exception {
        ManagedLedgerConfig config = persistenceConfig(true).setMaxEntriesPerLedger(2);
        ManagedLedger ledger = factory.open("batch-ack-last-two-holes", config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
            List<Batch> batches = new ArrayList<>();
            for (int width : List.of(1, 65, 1, 1)) {
                batches.add(new Batch(ledger.addEntry(new byte[]{1}, width), new boolean[width]));
            }
            assertThat(batches.get(1).position().getLedgerId()).isNotEqualTo(batches.get(2).position().getLedgerId());
            deleteGroup(cursor, batches, List.of(new Ack(Kind.WHOLE, 0, List.of()),
                    new Ack(Kind.INDIVIDUAL, 1, IntStream.range(1, 64).boxed().toList()),
                    new Ack(Kind.WHOLE, 2, List.of())));
            assertThat(cursor.getBatchPositionAckSet(batches.get(1).position())).containsExactly(1L, 1L);
            Ack lastBit = new Ack(Kind.INDIVIDUAL, 1, List.of(64));
            deleteGroup(cursor, batches, List.of(lastBit, lastBit));
            deleteGroup(cursor, batches, List.of(new Ack(Kind.INDIVIDUAL, 1, List.of(0))));
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(batches.get(2).position());
            ledger.close();
            ledger = factory.open("batch-ack-last-two-holes", config);
            assertState((ManagedCursorImpl) ledger.openCursor(CURSOR_NAME), batches);
        } finally {
            ledger.close();
        }
    }

    private static void deleteGroup(ManagedCursorImpl cursor, List<Batch> batches, List<Ack> acks)
            throws ManagedLedgerException, InterruptedException {
        List<Position> positions = acks.stream().map(ack -> {
            Batch batch = batches.get(ack.batch());
            return ack.kind() == Kind.WHOLE ? batch.position() : positionWithAckSet(batch, ack.indices());
        }).toList();
        cursor.delete(positions);
        for (Ack ack : acks) {
            applyToModel(batches, ack);
        }
        assertState(cursor, batches);
    }

    @DataProvider
    public Object[][] checkpointTransitionSeeds() {
        return new Object[][] {{0x5EEDL}, {0xC0FFEE42L}, {0xBAD5EEDL}};
    }

    @Test(dataProvider = "checkpointTransitionSeeds", timeOut = 30000)
    public void sameSubscriptionCrossesMetadataRangeThresholdInBothDirections(long seed) throws Exception {
        int threshold = 2;
        ManagedLedgerConfig config = persistenceConfig(true).setMaxEntriesPerLedger(32)
                .setMaxUnackedRangesToPersistInMetadataStore(threshold);
        String name = "batch-ack-carrier-transition-" + seed;
        Random random = new Random(seed);
        int firstIsland = random.nextInt(6, 10);
        int[][] newDeletes = {{0, 2}, {4}, {1}, {6}, {3, 5}};
        int[] expectedRangeCounts = {2, 3, 2, 3, 1};
        List<Batch> batches = new ArrayList<>();
        List<String> history = new ArrayList<>();
        ManagedLedger ledger = factory.open(name, config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
            for (int index = 0; index <= 20; index++) {
                append(ledger, batches, history, index == 20 ? random.nextInt(140, 193) : 1);
            }
            for (int phase = 0; phase < newDeletes.length; phase++) {
                // Advancing a prefix marker also opens a writable cursor ledger after recovery.
                acknowledge(cursor, batches, history, new Ack(Kind.CUMULATIVE, phase, List.of(0)));
                for (int offset : newDeletes[phase]) {
                    acknowledge(cursor, batches, history, new Ack(Kind.WHOLE, firstIsland + offset, List.of()));
                }
                acknowledge(cursor, batches, history,
                        new Ack(Kind.INDIVIDUAL, 20, List.of(phase, 64 + phase, 128 + phase)));
                assertThat(cursor.getTotalNonContiguousDeletedMessagesRange()).as("ranges at phase %s", phase)
                        .isEqualTo(expectedRangeCounts[phase]);
                ledger.close();
                boolean useMetadataStore = expectedRangeCounts[phase] <= threshold;
                assertPersistedCheckpoint(name, useMetadataStore, batches);
                ledger = factory.open(name, config);
                cursor = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
                assertState(cursor, batches);
            }
        } catch (Exception | AssertionError failure) {
            throw new AssertionError("seed=" + seed + ", first island=" + firstIsland + ", history=" + history,
                    failure);
        } finally {
            ledger.close();
        }
    }

    private void assertPersistedCheckpoint(String name, boolean useMetadataStore, List<Batch> batches)
            throws Exception {
        // Inspect the durable record before reopening can normalize the mark-delete position and publish a new ledger.
        byte[] bytes = metadataStore.get("/managed-ledgers/" + name + "/" + CURSOR_NAME)
                .get(5, TimeUnit.SECONDS).orElseThrow().getValue();
        ManagedCursorInfo cursorInfo = ((MetaStoreImpl) factory.getMetaStore()).parseManagedCursorInfo(bytes);
        long cursorLedgerId = cursorInfo.getCursorsLedgerId();
        if (useMetadataStore) {
            assertThat(cursorLedgerId).as("metadata store checkpoint is self-contained").isEqualTo(-1L);
            assertPersistedAckState(cursorInfo.getMarkDeleteLedgerId(), cursorInfo.getMarkDeleteEntryId(),
                    cursorInfo.getIndividualDeletedMessagesList(), cursorInfo.getBatchedEntryDeletionIndexInfosList(),
                    batches);
        } else {
            assertThat(cursorLedgerId).as("metadata identifies the BookKeeper checkpoint ledger").isNotNegative();
            assertThat(cursorInfo.getBatchedEntryDeletionIndexInfosList()).as("no inline bitmap snapshot").isEmpty();
            var handle = bkc.getLedgerMap().get(cursorLedgerId);
            assertThat(handle).as("published BookKeeper cursor ledger %s", cursorLedgerId).isNotNull();
            long lastEntry = handle.getLastAddConfirmed();
            assertThat(lastEntry).as("last persisted cursor entry").isNotNegative();
            try (LedgerEntries entries = handle.readAsync(lastEntry, lastEntry).get(5, TimeUnit.SECONDS)) {
                PositionInfo positionInfo = new PositionInfo();
                positionInfo.parseFrom(entries.getEntry(lastEntry).getEntryBytes());
                assertPersistedAckState(positionInfo.getLedgerId(), positionInfo.getEntryId(),
                        positionInfo.getIndividualDeletedMessagesList(),
                        positionInfo.getBatchedEntryDeletionIndexInfosList(), batches);
            }
        }
    }

    private static void assertPersistedAckState(long ledgerId, long entryId, List<MessageRange> ranges,
                                                List<BatchedEntryDeletionIndexInfo> persisted, List<Batch> batches) {
        Position markDelete = PositionFactory.create(ledgerId, entryId);
        long markedEntries = batches.stream().filter(batch -> batch.position().compareTo(markDelete) <= 0).count();
        assertThat(markedEntries).as("entries covered by persisted mark-delete").isEqualTo(firstPendingBatch(batches));
        Map<Position, List<Integer>> expected = new LinkedHashMap<>();
        for (Batch batch : batches) {
            List<Integer> pending = pendingIndices(batch);
            if (batch.position().compareTo(markDelete) > 0) {
                boolean covered = ranges.stream().anyMatch(range -> {
                    var lower = range.getLowerEndpoint();
                    var upper = range.getUpperEndpoint();
                    return batch.position().compareTo(lower.getLedgerId(), lower.getEntryId()) > 0
                            && batch.position().compareTo(upper.getLedgerId(), upper.getEntryId()) <= 0;
                });
                assertThat(covered).as("persisted individual ACK at %s", batch.position()).isEqualTo(pending.isEmpty());
            }
            if (!pending.isEmpty() && pending.size() < batch.acknowledged().length) {
                expected.put(batch.position(), pending);
            }
        }
        assertThat(persisted).as("persisted partial batch snapshots").hasSize(expected.size());
        for (BatchedEntryDeletionIndexInfo indexInfo : persisted) {
            Position position = PositionFactory.create(indexInfo.getPosition().getLedgerId(),
                    indexInfo.getPosition().getEntryId());
            List<Integer> expectedIndices = expected.remove(position);
            assertThat(expectedIndices).as("expected persisted bitmap at %s", position).isNotNull();
            long[] words = IntStream.range(0, indexInfo.getDeleteSetsCount()).mapToLong(indexInfo::getDeleteSetAt)
                    .toArray();
            assertThat(BitSet.valueOf(words).stream().boxed().toList()).as("persisted pending indices at %s", position)
                    .isEqualTo(expectedIndices);
        }
        assertThat(expected).as("all expected partial batches were present in the checkpoint").isEmpty();
    }

    private static ManagedLedgerConfig persistenceConfig(boolean metadataStore) {
        ManagedLedgerConfig config = defaultConfig()
                .setMaxEntriesPerLedger(3)
                .setRetentionTime(-1, TimeUnit.MILLISECONDS)
                .setRetentionSizeInMB(-1)
                .setThrottleMarkDelete(0)
                .setPersistIndividualAckAsLongArray(false)
                .setMaxUnackedRangesToPersistInMetadataStore(metadataStore ? 100 : -1);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        return config;
    }

    private static void acknowledgeSparsely(ManagedCursorImpl cursor, List<Batch> batches, List<String> history,
                                            int batchIndex, int width, Random random)
            throws ManagedLedgerException, InterruptedException {
        if (width == 1) {
            return;
        }
        int boundary = beforeHighestWord(width);
        List<Integer> indices = IntStream.concat(IntStream.of(boundary),
                random.ints(random.nextInt(1, 5), 1, width - 1))
                .distinct().sorted().boxed().toList();
        Ack sparse = new Ack(Kind.INDIVIDUAL, batchIndex, indices);
        acknowledge(cursor, batches, history, sparse);
        if (random.nextBoolean() || width == 65) {
            acknowledge(cursor, batches, history, sparse);
        }
    }

    private static void acknowledgeDensely(ManagedCursorImpl cursor, List<Batch> batches, List<String> history,
                                          int batchIndex, boolean[] model, Random random)
            throws ManagedLedgerException, InterruptedException {
        int width = model.length;
        if (width == 1) {
            acknowledge(cursor, batches, history, new Ack(Kind.INDIVIDUAL, batchIndex, List.of(0)));
            return;
        }
        int boundary = beforeHighestWord(width);
        int[] unacknowledged = IntStream.range(1, width - 1).filter(index -> !model[index]).toArray();
        int additional = unacknowledged[random.nextInt(unacknowledged.length)];
        assertThat(model[boundary]).as("the overlapping ACK includes the recovered boundary bit").isTrue();
        acknowledge(cursor, batches, history, new Ack(Kind.INDIVIDUAL, batchIndex, List.of(boundary, additional)));
        boolean keepFirst = width == 129 || width > 129 && random.nextBoolean();
        List<Integer> dense = IntStream.range(keepFirst ? 1 : 0, width - 1).boxed().toList();
        acknowledge(cursor, batches, history, new Ack(Kind.INDIVIDUAL, batchIndex, dense));
    }

    private static void acknowledgeHighestBits(ManagedCursorImpl cursor, List<Batch> batches, List<String> history,
                                               int batchIndex, int width, Random random)
            throws ManagedLedgerException, InterruptedException {
        Ack ack = switch (width) {
            case 1 -> new Ack(Kind.INDIVIDUAL, batchIndex, List.of(0));
            case 129 -> new Ack(Kind.INDIVIDUAL, batchIndex, List.of(127, 128));
            default -> width > 129 && random.nextBoolean()
                    ? new Ack(Kind.WHOLE, batchIndex, List.of())
                    : new Ack(Kind.INDIVIDUAL, batchIndex, List.of(0, width - 1));
        };
        acknowledge(cursor, batches, history, ack);
    }

    private static int beforeHighestWord(int width) {
        int highestWordStart = (width - 1) / Long.SIZE * Long.SIZE;
        return highestWordStart == 0 ? width - 2 : highestWordStart - 1;
    }

    private static void assertWordBoundaries(ManagedCursorImpl cursor, List<Batch> batches, int firstBatch,
                                             int denseSplit, Checkpoint checkpoint) {
        List<Batch> wordBoundaryBatches = batches.subList(firstBatch, batches.size());
        assertThat(wordBoundaryBatches).extracting(batch -> batch.acknowledged().length)
                .containsAll(WORD_BOUNDARY_WIDTHS);
        for (int index = firstBatch; index < batches.size(); index++) {
            Batch batch = batches.get(index);
            int width = batch.acknowledged().length;
            long[] pending = cursor.getBatchPositionAckSet(batch.position());
            Checkpoint batchCheckpoint = checkpoint;
            if (checkpoint == Checkpoint.DENSE_PREFIX) {
                boolean dense = index < denseSplit;
                batchCheckpoint = dense ? Checkpoint.DENSE : Checkpoint.SPARSE;
                if (width > 1) {
                    assertThat(pending).isNotNull();
                    long pendingBits = Arrays.stream(pending).map(Long::bitCount).sum();
                    if (dense) {
                        assertThat(pendingBits).as("pending indices in dense batch of width %s", width)
                                .isBetween(1L, 2L);
                    } else {
                        assertThat(pendingBits).as("pending indices in sparse batch of width %s", width)
                                .isGreaterThan(2L);
                    }
                }
            }
            if (batchCheckpoint == Checkpoint.SPARSE && width > 1) {
                assertThat(pending).as("highest pending word for width %s", width)
                        .hasSize((width - 1) / Long.SIZE + 1);
            } else if (batchCheckpoint == Checkpoint.DENSE) {
                switch (width) {
                    case 1 -> assertThat(pending).as("single-index ACK has no pending bitmap").isNull();
                    case 63 -> assertThat(pending).containsExactly(1L << 62);
                    case 64 -> assertThat(pending).containsExactly(Long.MIN_VALUE);
                    case 65 -> assertThat(pending).containsExactly(0L, 1L);
                    case 127 -> assertThat(pending).containsExactly(0L, 1L << 62);
                    case 128 -> assertThat(pending).containsExactly(0L, Long.MIN_VALUE);
                    case 129 -> assertThat(pending).containsExactly(1L, 0L, 1L);
                    default -> assertThat(pending).hasSize((width - 1) / Long.SIZE + 1);
                }
            } else if (batchCheckpoint == Checkpoint.HIGHEST_BITS_ACKED) {
                if (width == 129) {
                    assertThat(pending).as("acknowledging bit 128 drops the trailing bitmap words").containsExactly(1L);
                } else {
                    assertThat(pending).as("fully acknowledged bitmap at width %s", width).isNull();
                }
            }
        }
    }

    private static void append(ManagedLedger ledger, List<Batch> batches, List<String> history, int size)
            throws ManagedLedgerException, InterruptedException {
        history.add("append batch " + batches.size() + " with " + size + " indices");
        batches.add(new Batch(ledger.addEntry(batchPayload(batches.size()), size), new boolean[size]));
    }

    private static byte[] batchPayload(int index) {
        return ByteBuffer.allocate(Integer.BYTES).putInt(index).array();
    }

    private static Ack generateAck(Random random, List<Batch> batches) {
        int firstPending = firstPendingBatch(batches);
        int choice = random.nextInt(10);
        if (choice < 3) {
            int target = firstPending + random.nextInt(Math.min(3, batches.size() - firstPending));
            return new Ack(Kind.CUMULATIVE, target,
                    indicesBefore(1 + random.nextInt(batches.get(target).acknowledged().length - 1)));
        }
        int target = random.nextInt(batches.size());
        if (choice < 5) {
            return new Ack(Kind.WHOLE, target, List.of());
        }
        int batchSize = batches.get(target).acknowledged().length;
        List<Integer> indices = IntStream.range(0, 1 + random.nextInt(5))
                .mapToObj(ignored -> random.nextInt(batchSize))
                .distinct().sorted().toList();
        return new Ack(Kind.INDIVIDUAL, target, indices);
    }

    private static List<Integer> indicesBefore(int exclusiveEnd) {
        return IntStream.range(0, exclusiveEnd).boxed().toList();
    }

    private static void acknowledge(ManagedCursorImpl cursor, List<Batch> batches, List<String> history, Ack ack)
            throws ManagedLedgerException, InterruptedException {
        history.add(ack.toString());
        Batch batch = batches.get(ack.batch());
        if (ack.kind() == Kind.WHOLE) {
            cursor.delete(batch.position());
        } else {
            Position position = positionWithAckSet(batch, ack.indices());
            if (ack.kind() == Kind.CUMULATIVE) {
                cursor.markDelete(position);
            } else {
                cursor.delete(position);
            }
        }
        applyToModel(batches, ack);
        assertState(cursor, batches);
    }

    private static void applyToModel(List<Batch> batches, Ack ack) {
        if (ack.kind() == Kind.CUMULATIVE) {
            for (int index = 0; index < ack.batch(); index++) {
                Arrays.fill(batches.get(index).acknowledged(), true);
            }
        }
        boolean[] bits = batches.get(ack.batch()).acknowledged();
        if (ack.kind() == Kind.WHOLE) {
            Arrays.fill(bits, true);
        } else {
            for (int index : ack.indices()) {
                bits[index] = true;
            }
        }
    }

    private static Position positionWithAckSet(Batch batch, List<Integer> acknowledged) {
        BitSet pending = new BitSet();
        pending.set(0, batch.acknowledged().length);
        acknowledged.forEach(pending::clear);
        Position position = batch.position();
        return AckSetStateUtil.createPositionWithAckSet(position.getLedgerId(), position.getEntryId(),
                pending.toLongArray());
    }

    private static void assertState(ManagedCursorImpl cursor, List<Batch> batches) {
        Position markDelete = cursor.getMarkDeletedPosition();
        long markedEntries = batches.stream().filter(batch -> batch.position().compareTo(markDelete) <= 0).count();
        assertThat(markedEntries).as("entries covered by mark-delete").isEqualTo(firstPendingBatch(batches));
        int backlog = 0;
        for (int index = 0; index < batches.size(); index++) {
            Batch batch = batches.get(index);
            List<Integer> pending = pendingIndices(batch);
            assertThat(cursor.isMessageDeleted(batch.position())).as("entry deletion for batch %s", index)
                    .isEqualTo(pending.isEmpty());
            if (!pending.isEmpty()) {
                backlog++;
                // Dispatch consults the batch mask only for entries that remain readable.
                long[] stored = cursor.getBatchPositionAckSet(batch.position());
                if (pending.size() == batch.acknowledged().length) {
                    assertThat(stored).as("no partial ACK for batch %s", index).isNull();
                } else {
                    assertThat(stored).as("partial ACK for batch %s", index).isNotNull();
                    assertThat(BitSet.valueOf(stored).stream().boxed().toList())
                            .as("pending indices for batch %s", index).isEqualTo(pending);
                }
            }
        }
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).as("precise entry backlog").isEqualTo(backlog);
        assertThat(cursor.hasBacklog()).as("has entries in backlog").isEqualTo(backlog > 0);
    }

    private static void assertRecoveredReads(ManagedCursor cursor, List<Batch> batches)
            throws ManagedLedgerException, InterruptedException {
        List<Integer> expected = IntStream.range(0, batches.size())
                .filter(index -> !pendingIndices(batches.get(index)).isEmpty()).boxed().toList();
        int seen = 0;
        // Use the recovered read position. A partially acknowledged batch is still one readable ledger entry.
        while (seen < expected.size()) {
            int limit = Math.min(4, expected.size() - seen);
            List<Entry> entries = cursor.readEntries(limit);
            try {
                assertThat(entries).as("%s unread batches after reopen", cursor.getName()).hasSizeBetween(1, limit);
                for (Entry entry : entries) {
                    int index = expected.get(seen++);
                    assertThat(entry.getPosition()).as("position of batch %s", index)
                            .isEqualTo(batches.get(index).position());
                    assertThat(entry.getData()).as("payload of batch %s", index).isEqualTo(batchPayload(index));
                }
            } finally {
                entries.forEach(Entry::release);
            }
        }
        List<Entry> tail = cursor.readEntries(1);
        try {
            assertThat(tail).as("%s exhausted after the expected suffix", cursor.getName()).isEmpty();
        } finally {
            tail.forEach(Entry::release);
        }
    }

    private static List<Integer> pendingIndices(Batch batch) {
        return IntStream.range(0, batch.acknowledged().length)
                .filter(bit -> !batch.acknowledged()[bit]).boxed().toList();
    }

    private static int firstPendingBatch(List<Batch> batches) {
        for (int index = 0; index < batches.size(); index++) {
            for (boolean acknowledged : batches.get(index).acknowledged()) {
                if (!acknowledged) {
                    return index;
                }
            }
        }
        return batches.size();
    }

    private enum Checkpoint {
        SPARSE, DENSE_PREFIX, DENSE, HIGHEST_BITS_ACKED
    }

    private enum Kind {
        INDIVIDUAL, CUMULATIVE, WHOLE
    }

    private record Ack(Kind kind, int batch, List<Integer> indices) {
    }

    private record Batch(Position position, boolean[] acknowledged) {
    }
}
