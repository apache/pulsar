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
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorResetInProgressException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.Test;

public class ManagedCursorReadRecoveryPropertyTest extends MockedBookKeeperTestCase {
    private static final String LEDGER = "cursor-read-recovery";
    private static final int SIZE = 13;
    private final List<Position> positions = new ArrayList<>();
    private final List<String> trace = new ArrayList<>();

    private record Checkpoint(Position markDeleted, int next) {
    }

    @Test(timeOut = 3_600_000)
    public void testOnlyAcknowledgementsAfterResetSurviveRecovery() throws Exception {
        long seed = Long.getLong("pulsar.cursor.test.seed", 0x5EEDC0DEL);
        int cases = Integer.getInteger("pulsar.cursor.test.recoveries", 100);
        assertThat(cases).isPositive();
        Random seeds = new Random(seed);
        // Reuse two data ledgers. Backward resets must be able to revisit either of them.
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(7)
                .setRetentionTime(-1, TimeUnit.MILLISECONDS).setRetentionSizeInMB(-1).setThrottleMarkDelete(0);
        config.setReadAheadEnabled(false);
        config.setAutoSkipNonRecoverableData(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(LEDGER, config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("reader");
            cursor.setInactive();
            positions.clear();
            for (int i = 0; i < SIZE; i++) {
                positions.add(ledger.addEntry(new byte[] {(byte) i}));
            }
            assertThat(positions.getFirst().getLedgerId()).isLessThan(positions.getLast().getLedgerId());

            for (int i = 0; i < cases; i++) {
                long caseSeed = seeds.nextLong();
                trace.clear();
                trace.add("inline=" + ledger.isReadEntriesCallbackInline());
                try {
                    Checkpoint expected = raceReset(ledger, cursor, new Random(caseSeed));
                    trace.add("close and recover " + expected);
                    ledger.close();
                    config.setReadEntriesCallbackInline((i & 1) != 0);
                    ledger = (ManagedLedgerImpl) factory.open(LEDGER, config);
                    cursor = (ManagedCursorImpl) ledger.openCursor("reader");
                    cursor.setInactive();
                    verifyRecovery(cursor, expected);
                } catch (Exception | AssertionError error) {
                    throw new AssertionError("seed=" + seed + ", case=" + i + ", caseSeed=" + caseSeed
                            + ", positions=" + positions + ", operations=" + trace, error);
                }
            }
        } finally {
            ledger.close();
        }
    }

    private Checkpoint raceReset(ManagedLedgerImpl ledger, ManagedCursorImpl cursor, Random random) throws Exception {
        int head = random.nextInt(1, SIZE - 1);
        int from = random.nextInt(head, SIZE);
        int count = random.nextInt(1, SIZE + 1);
        int target = random.nextInt(SIZE - 1);
        Position previous = target == 0 ? PositionFactory.create(positions.getFirst().getLedgerId(), -1)
                : positions.get(target - 1);
        trace.add("reset to " + head + ", seek to " + from);
        // Establish a writable cursor ledger after recovery, before gating the next checkpoint.
        cursor.resetCursor(positions.get(head));
        cursor.seek(positions.get(from));
        ledger.entryCache.clear();

        CompletableFuture<Void> releaseReset = bkc.addEntryResponseGate();
        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        try {
            trace.add("hold reset to " + target);
            var reset = resetAsync(cursor, positions.get(target));
            // The reset is submitted on this ordered executor. A read admitted first would block the reset.
            CompletableFuture<Void> submitted = new CompletableFuture<>();
            ledger.getExecutor().execute(() -> submitted.complete(null));
            submitted.get(5, TimeUnit.SECONDS);
            assertThat(cursor.inProgressMarkDeletePersistPosition).isEqualTo(previous);
            assertThat(reset).isNotDone();

            CompletableFuture<Void> started = new CompletableFuture<>();
            bkc.setReadHandleInterceptor((id, first, last, entries) -> {
                started.complete(null);
                return releaseRead.whenComplete((ignored, error) -> {
                    if (error != null) {
                        entries.close();
                    }
                }).thenApply(ignored -> entries);
            });
            trace.add("hold read of " + count);
            var old = read(cursor, count);
            started.get(5, TimeUnit.SECONDS);
            int deleted = random.nextInt(Math.max(head, target), SIZE);
            trace.add("individual ACK " + deleted);
            // Once the checkpoint has been submitted, an individual ACK cannot join that reset.
            var rejected = deleteAsync(cursor, positions.get(deleted));
            assertThatThrownBy(() -> rejected.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(CursorResetInProgressException.class);
            if (random.nextBoolean()) {
                int seek = random.nextInt(head, SIZE);
                trace.add("seek to " + seek + " before reset completes");
                cursor.seek(positions.get(seek));
            }

            trace.add("complete reset");
            releaseReset.complete(null);
            reset.get(5, TimeUnit.SECONDS);
            assertThat(cursor.getReadPosition()).isEqualTo(positions.get(target));
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(previous);
            assertThat(cursor.isMessageDeleted(positions.get(deleted))).isFalse();

            Checkpoint expected = new Checkpoint(previous, target);
            boolean failWrite = false;
            CompletableFuture<Void> ack = CompletableFuture.completedFuture(null);
            if (random.nextBoolean()) {
                int next = random.nextInt(target + 1, SIZE);
                Position acknowledged = positions.get(next - 1);
                // At a ledger boundary a cumulative ACK persists the next ledger's -1 marker.
                Position persisted = positions.get(next).getEntryId() == 0
                        ? PositionFactory.create(positions.get(next).getLedgerId(), -1) : acknowledged;
                expected = new Checkpoint(persisted, next);
                trace.add("cumulative ACK " + (next - 1) + " behind old read");
                ack = ManagedLedgerUtils.markDelete(cursor, acknowledged, null);
                assertThat(ack).isNotDone();
                failWrite = random.nextInt(8) == 0;
                if (failWrite) {
                    trace.add("fail cursor ledger write, fall back to metadata store");
                    bkc.addEntryFailAfter(0, BKException.Code.WriteException);
                }
            }
            int live = expected.next();
            if (random.nextBoolean()) {
                live = random.nextInt(live, SIZE);
                trace.add("seek to " + live + " after reset");
                cursor.seek(positions.get(live));
            }
            if (random.nextInt(4) == 0) {
                trace.add("old read reports missing ledger");
                releaseRead.completeExceptionally(BKException.create(BKException.Code.NoSuchLedgerExistsException));
                assertThatThrownBy(() -> old.get(5, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(NonRecoverableLedgerException.class);
            } else {
                trace.add("complete old read");
                releaseRead.complete(null);
                assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
            }
            ack.get(5, TimeUnit.SECONDS);
            assertThat(cursor.getPendingReadOpsCount()).isZero();
            assertThat(cursor.getReadPosition()).isEqualTo(positions.get(live));
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(expected.markDeleted());
            bkc.setReadHandleInterceptor(null);
            verifyCheckpoint(cursor, expected.markDeleted(), failWrite);
            return expected;
        } finally {
            bkc.setReadHandleInterceptor(null);
            releaseReset.complete(null);
            releaseRead.complete(null);
        }
    }

    // A graceful close can write a new snapshot and hide a lost update. Inspect the stored checkpoint first.
    private void verifyCheckpoint(ManagedCursorImpl cursor, Position expected, boolean failWrite) throws Exception {
        var metadata = factory.getManagedLedgerInfo(LEDGER).cursors.get(cursor.getName());
        if (failWrite) {
            assertThat(metadata.cursorsLedgerId).as("fallback to metadata store").isEqualTo(-1L);
            assertThat(metadata.markDelete.ledgerId).isEqualTo(expected.getLedgerId());
            assertThat(metadata.markDelete.entryId).isEqualTo(expected.getEntryId());
            assertThat(metadata.individualDeletedMessages).isNullOrEmpty();
        } else {
            var handle = cursor.cursorLedger;
            assertThat(metadata.cursorsLedgerId).isEqualTo(handle.getId());
            long last = handle.getLastAddConfirmed();
            try (var entries = handle.readAsync(last, last).get(5, TimeUnit.SECONDS)) {
                PositionInfo persisted = new PositionInfo();
                persisted.parseFrom(entries.getEntry(last).getEntryBytes());
                assertThat(persisted.getLedgerId()).isEqualTo(expected.getLedgerId());
                assertThat(persisted.getEntryId()).isEqualTo(expected.getEntryId());
                assertThat(persisted.getIndividualDeletedMessagesCount()).isZero();
            }
        }
    }

    private void verifyRecovery(ManagedCursor cursor, Checkpoint expected) throws Exception {
        trace.add("recovered mark=" + cursor.getPersistentMarkDeletedPosition() + ", next=" + cursor.getReadPosition());
        Position next = positions.get(expected.next());
        // A close can normalize the last entry of a closed ledger to the following ledger's -1 marker.
        Position recovered = cursor.getPersistentMarkDeletedPosition();
        if (next.getEntryId() == 0) {
            assertThat(recovered).isIn(expected.markDeleted(), PositionFactory.create(next.getLedgerId(), -1));
        } else {
            assertThat(recovered).isEqualTo(expected.markDeleted());
        }
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(recovered);
        assertThat(cursor.getReadPosition()).isEqualTo(next);
        List<Position> suffix = positions.subList(expected.next(), SIZE);
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(suffix.getFirst());
        if (suffix.size() > 1) {
            assertThat(read(cursor, SIZE).get(5, TimeUnit.SECONDS))
                    .containsExactlyElementsOf(suffix.subList(1, suffix.size()));
        }
        assertThat(cursor.hasMoreEntries()).isFalse();
    }

    private static CompletableFuture<List<Position>> read(ManagedCursor cursor, int count) {
        return ManagedLedgerUtils.readEntries(cursor, count, PositionFactory.LATEST).thenApply(entries -> {
            try {
                return entries.stream().map(Entry::getPosition).toList();
            } finally {
                entries.forEach(Entry::release);
            }
        });
    }

    private static CompletableFuture<Void> resetAsync(ManagedCursor cursor, Position target) {
        var result = new CompletableFuture<Void>();
        cursor.asyncResetCursor(target, false, new ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                result.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        });
        return result;
    }

    private static CompletableFuture<Void> deleteAsync(ManagedCursor cursor, Position position) {
        var result = new CompletableFuture<Void>();
        cursor.asyncDelete(position, new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                result.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
    }
}
