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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ConcurrentWaitCallbackException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Model the log as numbered messages, with a bit per acknowledged message. Only storage completion is
 * controlled. Admission, filtering, position changes, replay and the final drain all use the real cursor.
 */
public class ManagedCursorReadStateMachineTest extends MockedBookKeeperTestCase {
    private static final int SIZE = 12;
    private static final String PREFIX = "pulsar.cursor.test.";

    @DataProvider
    public Object[][] callbackModes() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "callbackModes", timeOut = 1_800_000)
    public void testReadHistory(boolean inline) throws Exception {
        int sequences = Integer.getInteger(PREFIX + "sequences", 250);
        int steps = Integer.getInteger(PREFIX + "steps", 50);
        long base = Long.getLong(PREFIX + "seed", 0x51A7EL);
        assertThat(sequences).isPositive();
        assertThat(steps).isPositive();
        @Cleanup("shutdown") ManagedLedgerFactoryImpl controlled = controlledFactory();
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setThrottleMarkDelete(0)
                .setReadEntriesCallbackInline(inline).setMaxEntriesPerLedger(SIZE + 1);
        config.setReadAheadEnabled(false);
        config.setNewEntriesCheckDelayInMillis(0);
        @Cleanup ManagedLedgerImpl ledger = (ManagedLedgerImpl) controlled.open("model-" + inline, config);
        ledger.openCursor("pin");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < SIZE; i++) {
            positions.add(ledger.addEntry(new byte[] {(byte) i}));
        }
        positions.add(positions.getLast().getNext());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        for (int i = 0; i < sequences; i++) {
            long seed = base + i;
            Random random = new Random(seed);
            List<Step> history = IntStream.range(0, steps).mapToObj(j -> Step.next(random)).toList();
            try {
                new Model(cursor, positions).run(history);
            } catch (AssertionError | Exception failure) {
                List<Step> reduced = history;
                if (failure instanceof AssertionError assertion) {
                    try {
                        reduced = shrink(ledger, positions, history, assertion);
                    } catch (Exception shrinkFailure) {
                        failure.addSuppressed(shrinkFailure);
                    }
                }
                throw new AssertionError("inline=" + inline + ", seed=" + seed + ", steps=" + steps
                        + ", reduced history=" + reduced, failure);
            }
        }
    }

    private ManagedLedgerFactoryImpl controlledFactory() throws Exception {
        return new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    protected void asyncReadEntry(ReadHandle ledger, long first, long last,
                                                  OpReadEntry op, Object ctx) {
                        if (ctx instanceof Pending pending) {
                            pending.request.complete(new Request(first, last, op));
                        } else {
                            super.asyncReadEntry(ledger, first, last, op, ctx);
                        }
                    }
                };
            }
        };
    }

    private enum Action {
        READ, COMPLETE, FAIL, SEEK, SAME_POSITION, REWIND, RESET, ACK, CUMULATIVE_ACK, REPLAY, WAIT, CANCEL
    }

    private record Step(Action action, int value) {
        static Step next(Random random) {
            Action action = switch (random.nextInt(18)) {
                case 0, 1, 2, 3 -> Action.READ;
                case 4, 5, 6 -> Action.COMPLETE;
                case 7 -> Action.FAIL;
                case 8 -> Action.SEEK;
                case 9 -> Action.SAME_POSITION;
                case 10 -> Action.REWIND;
                case 11 -> Action.RESET;
                case 12, 13 -> Action.ACK;
                case 14 -> Action.CUMULATIVE_ACK;
                case 15 -> Action.REPLAY;
                case 16 -> Action.WAIT;
                default -> Action.CANCEL;
            };
            return new Step(action, random.nextInt(SIZE));
        }

        @Override
        public String toString() {
            return switch (action) {
                case READ -> "READ(" + (1 + value % 4) + ")";
                case SAME_POSITION, WAIT, CANCEL, REWIND -> action.toString();
                default -> action + "(" + value + ")";
            };
        }
    }

    private record Request(long first, long last, OpReadEntry op) {
    }

    private static class Pending implements ReadEntriesCallback {
        final CompletableFuture<Request> request = new CompletableFuture<>();
        final CompletableFuture<List<Integer>> result = new CompletableFuture<>();
        final AtomicInteger callbacks = new AtomicInteger();
        final int first;
        final int end;

        Pending(int first, int end) {
            this.first = first;
            this.end = end;
        }

        @Override
        public void readEntriesComplete(List<Entry> entries, Object ctx) {
            callbacks.incrementAndGet();
            result.complete(idsAndRelease(entries));
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            callbacks.incrementAndGet();
            result.completeExceptionally(exception);
        }
    }

    private static List<Integer> idsAndRelease(List<Entry> entries) {
        try {
            return entries.stream().map(e -> Math.toIntExact(e.getEntryId())).toList();
        } finally {
            entries.forEach(Entry::release);
        }
    }

    private static class Model {
        private final ManagedCursorImpl cursor;
        private final List<Position> positions;
        private final BitSet acknowledged = new BitSet(SIZE);
        private final List<Pending> pending = new ArrayList<>();
        private final List<Pending> cancelled = new ArrayList<>();
        private Pending owner;
        private int head;

        Model(ManagedCursorImpl cursor, List<Position> positions) {
            this.cursor = cursor;
            this.positions = positions;
        }

        void run(List<Step> history) throws Exception {
            cursor.resetCursor(positions.getFirst());
            try {
                for (Step step : history) {
                    apply(step);
                    checkState();
                }
                while (!pending.isEmpty()) {
                    finish(pending.size() - 1, -1);
                    checkState();
                }
                if (isWaiting()) {
                    cancel();
                }
                drain(head);
                cursor.rewind();
                drain(0);
                for (Pending p : cancelled) {
                    assertThat(p.callbacks.get()).as("cancelled wait").isZero();
                }
            } finally {
                cursor.cancelPendingReadRequest();
                for (Pending p : pending) {
                    Request request = p.request.getNow(null);
                    if (request != null && !p.result.isDone()) {
                        request.op.readEntriesFailed(new ManagedLedgerException("test cleanup"), p);
                    }
                }
            }
        }

        private void apply(Step step) throws Exception {
            int id = step.value;
            switch (step.action) {
                case READ -> start(1 + id % 4);
                case WAIT -> {
                    cursor.seek(positions.get(SIZE));
                    invalidate();
                    head = SIZE;
                    owner = new Pending(SIZE, SIZE);
                    cursor.asyncReadEntriesOrWait(1, owner, owner, PositionFactory.LATEST);
                }
                case CANCEL -> cancel();
                case COMPLETE, FAIL -> {
                    if (!pending.isEmpty()) {
                        finish(id % pending.size(), step.action == Action.FAIL ? id : -1);
                    }
                }
                case RESET -> {
                    cursor.resetCursor(positions.get(id));
                    acknowledged.clear();
                    acknowledged.set(0, id);
                    head = id;
                    invalidate();
                }
                case REWIND -> {
                    cursor.rewind();
                    head = acknowledged.nextClearBit(0);
                    invalidate();
                }
                case SEEK, SAME_POSITION -> {
                    int target = step.action == Action.SAME_POSITION ? head : id;
                    cursor.seek(positions.get(target));
                    head = Math.max(target, acknowledged.nextClearBit(0));
                    invalidate();
                }
                case ACK, CUMULATIVE_ACK -> {
                    if (id >= acknowledged.nextClearBit(0)
                            && (step.action == Action.CUMULATIVE_ACK || !acknowledged.get(id))) {
                        if (step.action == Action.ACK) {
                            cursor.delete(positions.get(id));
                            acknowledged.set(id);
                        } else {
                            cursor.markDelete(positions.get(id));
                            acknowledged.set(0, id + 1);
                        }
                        head = Math.max(head, acknowledged.nextClearBit(0));
                    }
                }
                case REPLAY -> {
                    int target = id % 2 == 0 && head < SIZE ? head : id;
                    Pending replay = new Pending(target, target + 1);
                    cursor.asyncReplayEntries(Set.of(positions.get(target)), replay, replay);
                    assertThat(replay.result.get(5, SECONDS)).as("replay").isEqualTo(visible(target, target + 1));
                    assertThat(replay.callbacks.get()).isOne();
                    if (target == head && !acknowledged.get(target)) {
                        head++;
                    }
                }
            }
        }

        private boolean isWaiting() {
            return owner != null && owner.first == SIZE;
        }

        private void cancel() {
            assertThat(cursor.cancelPendingReadRequest()).isEqualTo(isWaiting());
            if (isWaiting()) {
                cancelled.add(owner);
                owner = null;
            }
        }

        private void invalidate() throws Exception {
            if (isWaiting()) {
                assertThat(cursor.hasPendingReadRequest()).as("displaced wait").isFalse();
                assertThat(owner.result.get(5, SECONDS)).isEmpty();
                assertThat(owner.callbacks.get()).isOne();
            }
            owner = null;
        }

        private void start(int count) throws Exception {
            if (owner != null) {
                assertThatThrownBy(() -> ManagedLedgerUtils.readEntries(cursor, 1, PositionFactory.LATEST)
                        .thenApply(ManagedCursorReadStateMachineTest::idsAndRelease).get(5, SECONDS))
                        .hasCauseInstanceOf(ConcurrentWaitCallbackException.class);
                return;
            }
            // Keep each injected response contiguous. An ACK can still create holes while it is in flight.
            int end = Math.min(head + count, SIZE);
            int deleted = acknowledged.nextSetBit(head);
            if (deleted >= 0) {
                end = Math.min(end, deleted);
            }
            if (head == end) {
                return;
            }
            owner = new Pending(head, end);
            pending.add(owner);
            cursor.asyncReadEntries(end - head, owner, owner, positions.get(end - 1));
            Request request = owner.request.get(5, SECONDS);
            assertThat(request.first).isEqualTo(head);
            assertThat(request.last).isEqualTo(end - 1);
        }

        private void finish(int index, int failureOffset) throws Exception {
            Pending p = pending.remove(index);
            Request request = p.request.get(5, SECONDS);
            boolean failed = failureOffset >= 0;
            int end = failed ? p.first + failureOffset % (p.end - p.first) : p.end;
            AtomicInteger released = new AtomicInteger();
            List<Entry> entries = new ArrayList<>();
            for (int i = p.first; i < end; i++) {
                EntryImpl entry = EntryImpl.create(positions.get(i).getLedgerId(), i, new byte[] {(byte) i});
                entry.onDeallocate(released::incrementAndGet);
                entries.add(entry);
            }
            List<Integer> expected = p == owner ? visible(Math.max(head, p.first), end) : List.of();
            if (failed) {
                // A failed later range may still deliver a contiguous prefix. The failed suffix must be retried.
                ManagedLedgerException error = new TooManyRequestsException("injected read failure");
                request.op.readEntriesFailedGuarded(entries, error, p);
                if (expected.isEmpty()) {
                    assertThatThrownBy(() -> p.result.get(5, SECONDS)).hasCause(error);
                } else {
                    assertThat(p.result.get(5, SECONDS)).as("partial delivery").isEqualTo(expected);
                    head = expected.getLast() + 1;
                }
            } else {
                request.op.readEntriesComplete(entries, p);
                assertThat(p.result.get(5, SECONDS)).as("delivery").isEqualTo(expected);
                if (p == owner) {
                    head = Math.max(head, acknowledged.get(end - 1) ? acknowledged.nextClearBit(end) : end);
                }
            }
            if (p == owner) {
                owner = null;
            }
            assertThat(released.get()).as("released entries").isEqualTo(end - p.first);
            assertThat(p.callbacks.get()).isOne();
        }

        private List<Integer> visible(int begin, int end) {
            return IntStream.range(begin, end).filter(i -> !acknowledged.get(i)).boxed().toList();
        }

        private void checkState() {
            assertThat(cursor.hasPendingReadRequest()).as("waiting").isEqualTo(isWaiting());
            assertThat(cursor.getPendingReadOpsCount()).as("pending reads").isEqualTo(pending.size());
            assertThat(cursor.getReadPosition()).as("next read").isEqualTo(positions.get(head));
            assertThat(cursor.getMarkDeletedPosition().getEntryId()).as("ACK prefix")
                    .isEqualTo(acknowledged.nextClearBit(0) - 1);
            assertThat(cursor.getNumberOfEntriesInBacklog(false)).as("backlog")
                    .isEqualTo(SIZE - acknowledged.cardinality());
            for (int i = 0; i < SIZE; i++) {
                assertThat(cursor.isMessageDeleted(positions.get(i))).as("ACK at %d", i).isEqualTo(acknowledged.get(i));
            }
        }

        private void drain(int from) throws Exception {
            List<Integer> actual = ManagedLedgerUtils.readEntries(cursor, SIZE, PositionFactory.LATEST)
                    .thenApply(ManagedCursorReadStateMachineTest::idsAndRelease).get(5, SECONDS);
            assertThat(actual).as("drain from %d", from).isEqualTo(visible(from, SIZE));
            assertThat(cursor.hasMoreEntries()).isFalse();
            assertThat(cursor.getPendingReadOpsCount()).isZero();
        }
    }

    // Delta-debug a failing history on fresh cursors, retaining only failures at the same assertion.
    private static List<Step> shrink(ManagedLedgerImpl ledger, List<Position> positions, List<Step> history,
                                     AssertionError original) throws Exception {
        int attempts = 0;
        for (int width = history.size() / 2; width > 0; width /= 2) {
            for (int i = 0; i < history.size() && attempts++ < 64;) {
                List<Step> candidate = new ArrayList<>(history);
                candidate.subList(i, Math.min(i + width, history.size())).clear();
                @Cleanup ManagedCursorImpl fresh =
                        (ManagedCursorImpl) ledger.newNonDurableCursor(PositionFactory.EARLIEST);
                try {
                    new Model(fresh, positions).run(candidate);
                } catch (AssertionError failure) {
                    if (failure.getClass() == original.getClass() && site(failure).equals(site(original))) {
                        history = candidate;
                        continue;
                    }
                }
                i += width;
            }
        }
        return history;
    }

    private static StackTraceElement site(Throwable error) {
        return Arrays.stream(error.getStackTrace())
                .filter(frame -> frame.getClassName().equals(Model.class.getName())).findFirst().orElseThrow();
    }
}
