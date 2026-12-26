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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.ThreadBoundExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.EntryReadCountHandler;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ConcurrentWaitCallbackException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.LedgerNotExistException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.DirectThreadBoundExecutor;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.Test;

/**
 * Schedule storage responses and callback delivery independently. Only the cache boundary and the completion
 * executor are controlled. The cursor admits, commits, filters and releases every read through the normal APIs.
 */
public class ManagedCursorReadInterleavingTest extends MockedBookKeeperTestCase {
    private final ArrayDeque<Runnable> deliveries = new ArrayDeque<>();
    private final StringBuilder trace = new StringBuilder();
    private ManagedLedgerFactoryImpl controlledFactory;
    private ManagedLedgerImpl ledger;
    private ManagedCursorImpl reader;
    private ManagedCursorImpl observer;
    private Position first;
    private Position second;
    private volatile Thread driver;
    private boolean queueCompletion;
    private Runnable onAdvance;

    @Override
    protected void setUpTestCase() throws Exception {
        ThreadBoundExecutor inline = new DirectThreadBoundExecutor();
        // A soak run must not retain the invocations or the tasks they captured.
        ThreadBoundExecutor delayed = mock(ThreadBoundExecutor.class, withSettings().stubOnly());
        doAnswer(call -> {
            deliveries.addLast(call.getArgument(0));
            return null;
        }).when(delayed).execute(any(Runnable.class));
        controlledFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    public ThreadBoundExecutor getExecutor() {
                        if (Thread.currentThread() == driver) {
                            return queueCompletion ? delayed : inline;
                        }
                        return super.getExecutor();
                    }

                    @Override
                    protected void asyncReadEntry(ReadHandle handle, long from, long to, OpReadEntry op, Object ctx) {
                        Read read = (Read) ctx;
                        assertThat(read.storage).isNull();
                        assertThat(from).isEqualTo(to);
                        assertThat(PositionFactory.create(handle.getId(), from)).isEqualTo(read.start);
                        read.storage = op;
                    }

                    @Override
                    public void onCursorReadPositionUpdated(ManagedCursorImpl cursor, Position position) {
                        super.onCursorReadPositionUpdated(cursor, position);
                        if (cursor == reader && onAdvance != null) {
                            Runnable action = onAdvance;
                            onAdvance = null;
                            action.run();
                        }
                    }
                };
            }
        };

        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(4).setThrottleMarkDelete(0)
                .setReadEntriesCallbackInline(false);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setReadAheadEnabled(false);
        config.setAutoSkipNonRecoverableData(true);
        ledger = (ManagedLedgerImpl) controlledFactory.open("interleaved-reads", config);
        // A durable cursor retains the closed ledger even when a schedule closes the reader.
        ledger.openCursor("retention");
        observer = (ManagedCursorImpl) ledger.newNonDurableCursor(PositionFactory.LATEST, "observer");
        reader = (ManagedCursorImpl) ledger.newNonDurableCursor(PositionFactory.LATEST, "reader");
        first = ledger.addEntry(new byte[] {1});
        second = ledger.addEntry(new byte[] {2});
        ledger.addEntry(new byte[] {3});
        ledger.addEntry(new byte[] {4});
        Position nextLedger = ledger.addEntry(new byte[] {5});
        assertThat(nextLedger.getLedgerId()).isNotEqualTo(first.getLedgerId());
        // All dispatches must synchronously reach the controllable cache boundary.
        ledger.getLedgerHandle(first.getLedgerId()).get(10, TimeUnit.SECONDS);
    }

    @Override
    protected void cleanUpTestCase() throws Exception {
        driver = null;
        while (!deliveries.isEmpty()) {
            deliveries.removeFirst().run();
        }
        controlledFactory.shutdown();
    }

    private static final class Read implements ReadEntriesCallback {
        final Position start;
        ReadEntriesCallback storage;
        ByteBuf data;
        EntryReadCountHandler readCount;
        int calls;
        Object context;
        List<Position> delivered;
        ManagedLedgerException error;

        Read(Position start) {
            this.start = start;
        }

        void succeed() {
            data = Unpooled.wrappedBuffer(new byte[] {1});
            Entry entry = EntryImpl.create(start, data, 1);
            readCount = entry.getReadCountHandler();
            data.release();
            storage.readEntriesComplete(List.of(entry), this);
        }

        void fail(ManagedLedgerException failure) {
            storage.readEntriesFailed(failure, this);
        }

        @Override
        public void readEntriesComplete(List<Entry> entries, Object ctx) {
            calls++;
            context = ctx;
            try {
                delivered = entries.stream().map(Entry::getPosition).toList();
            } finally {
                entries.forEach(Entry::release);
            }
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException failure, Object ctx) {
            calls++;
            context = ctx;
            error = failure;
        }

        // Check outside callback code. The production path catches exceptions thrown from user callbacks.
        void check(boolean expectEntry) {
            assertThat(calls).isOne();
            assertThat(context).isSameAs(this);
            assertThat(error).isNull();
            assertThat(delivered).isEqualTo(expectEntry ? List.of(start) : List.of());
            if (data != null) {
                assertThat(data.refCnt()).isZero();
            }
        }

        void checkFailure(Class<? extends ManagedLedgerException> type) {
            assertThat(calls).isOne();
            assertThat(context).isSameAs(this);
            assertThat(delivered).isNull();
            assertThat(error).isInstanceOf(type);
        }
    }

    private Read issue(boolean wait) {
        Read read = new Read(reader.getReadPosition());
        // Bound this read to its requested entry, so an ACK that consumes it cannot extend it to the next entry.
        if (wait) {
            reader.asyncReadEntriesOrWait(1, read, read, read.start);
        } else {
            reader.asyncReadEntries(1, read, read, read.start);
        }
        assertThat(read.calls).isZero();
        assertThat(read.storage).isNotNull();
        return read;
    }

    private void checkBusy() {
        Read overlap = new Read(reader.getReadPosition());
        reader.asyncReadEntries(1, overlap, overlap, overlap.start);
        overlap.checkFailure(ConcurrentWaitCallbackException.class);
        assertThat(overlap.storage).isNull();
    }

    @Test(timeOut = 30000)
    public void testEveryCompletionOrderAcrossThreeAndFourGenerations() throws Exception {
        driver = Thread.currentThread();
        for (int generations : List.of(3, 4)) {
            List<Integer> order = new ArrayList<>();
            for (int i = 0; i < generations; i++) {
                order.add(i);
            }
            permute(order, 0);
        }
    }

    private void permute(List<Integer> order, int index) throws Exception {
        if (index == order.size()) {
            // The starts are A, B, A and A, B, A, A. Every ordering includes a return to A.
            runSchedule(order, Change.NONE, false, null);
            runSchedule(order, Change.RETRY, false, null);
            return;
        }
        for (int i = index; i < order.size(); i++) {
            Collections.swap(order, index, i);
            permute(order, index + 1);
            Collections.swap(order, index, i);
        }
    }

    private enum Change {
        NONE, ACK, RESET, SEEK_SAME, REWIND, CLOSE, RETRY
    }

    @Test(timeOut = 30000)
    public void testChangesOnBothSidesOfCommit() throws Exception {
        driver = Thread.currentThread();
        for (Change change : Change.values()) {
            // Complete the newest I/O first. Its delivery is queued until after the change.
            runSchedule(List.of(2, 0, 1), change, false, null);
            runSchedule(List.of(2, 1, 0), change, true, null);
        }
    }

    @Test(timeOut = 3_600_000)
    public void testRandomStorageAndDeliverySchedules() throws Exception {
        driver = Thread.currentThread();
        long seed = Long.getLong("pulsar.cursor.test.seed", 0x5EEDC0DEL);
        int schedules = Integer.getInteger("pulsar.cursor.test.schedules", 1000);
        assertThat(schedules).isPositive();
        Random random = new Random(seed);
        Change[] changes = Change.values();
        for (int i = 0; i < schedules; i++) {
            List<Integer> order = new ArrayList<>(List.of(0, 1, 2));
            if (random.nextBoolean()) {
                order.add(3);
            }
            Collections.shuffle(order, random);
            try {
                runSchedule(order, changes[random.nextInt(changes.length)], random.nextBoolean(), random);
            } catch (Throwable error) {
                throw new AssertionError("seed=" + seed + ", schedule=" + i, error);
            }
        }
    }

    private void runSchedule(List<Integer> order, Change change, boolean beforeCommit, Random random) throws Exception {
        trace.setLength(0);
        trace.append("storage order=").append(order).append(", change=").append(change)
                .append(beforeCommit ? " before commit" : " after commit");
        try {
            if (reader.isClosed()) {
                ledger.deleteCursor(reader.getName());
                reader = (ManagedCursorImpl) ledger.newNonDurableCursor(ledger.getFirstPosition(), "reader");
            } else if (reader.isMessageDeleted(first)) {
                reader.resetCursor(first);
            }
            List<Read> reads = new ArrayList<>();
            for (int i = 0; i < order.size(); i++) {
                boolean useSecond = random == null ? i == 1 : random.nextBoolean();
                Position target = useSecond ? second : first;
                reader.seek(target);
                trace.append(" read").append(i).append('@').append(target);
                reads.add(issue(i % 2 == 0));
            }
            checkBusy();
            completeInOrder(reads, order, change, beforeCommit, random);
        } catch (Throwable error) {
            throw new AssertionError(trace.toString(), error);
        }
    }

    private Position applyChange(Change change, Position expected, Position start) throws Exception {
        trace.append(" apply ").append(change);
        switch (change) {
            case RESET -> reader.resetCursor(first);
            case REWIND -> reader.rewind();
            case SEEK_SAME -> reader.seek(expected);
            case ACK -> reader.markDelete(start);
            case CLOSE -> reader.close();
            default -> {
                return expected;
            }
        }
        return switch (change) {
            case RESET, REWIND -> first;
            case ACK -> start.getNext();
            default -> expected;
        };
    }

    private void completeInOrder(List<Read> reads, List<Integer> order, Change change, boolean beforeCommit,
                                 Random random) throws Exception {
        Read latest = reads.getLast();
        Read replacement = null;
        Position expected = latest.start;
        Position originalAck = reader.getMarkDeletedPosition();
        int pending = reads.size();
        for (int index : order) {
            Read read = reads.get(index);
            boolean current = read == latest;
            if (current && beforeCommit) {
                expected = applyChange(change, expected, latest.start);
            }
            trace.append(" complete").append(index);
            if (current && change == Change.RETRY) {
                read.fail(new TooManyRequestsException("retry"));
                read.checkFailure(TooManyRequestsException.class);
            } else if (!current && (random == null ? change == Change.RETRY && index == 0 : random.nextBoolean())) {
                trace.append(" lost");
                read.fail(new LedgerNotExistException("old read"));
                read.checkFailure(LedgerNotExistException.class);
            } else {
                queueCompletion = current || (random != null && random.nextBoolean());
                trace.append(queueCompletion ? " queued" : " inline");
                try {
                    read.succeed();
                    if (queueCompletion) {
                        assertThat(read.calls).isZero();
                    }
                } finally {
                    queueCompletion = false;
                }
                if (current && (!beforeCommit || change == Change.NONE || change == Change.ACK)) {
                    expected = latest.start.getNext();
                }
            }
            pending--;
            if (current && !beforeCommit) {
                expected = applyChange(change, expected, latest.start);
            }
            if (current && change != Change.CLOSE && change != Change.ACK && change != Change.NONE) {
                // Keep a new owner pending across all remaining responses, including the queued callback.
                trace.append(" replace@").append(expected);
                replacement = issue(false);
                pending++;
            }
            if (random == null || random.nextBoolean()) {
                deliverOne();
            }
            if (!reader.isClosed() && (replacement != null || latest.calls == 0)) {
                checkBusy();
            }
            assertThat(reader.getReadPosition()).isEqualTo(expected);
            assertThat(reader.getPendingReadOpsCount()).isEqualTo(pending);
        }
        while (!deliveries.isEmpty()) {
            deliverOne();
            if (replacement != null) {
                checkBusy();
            }
        }
        for (Read read : reads) {
            assertThat(read.calls).isOne();
            if (read.data != null) {
                boolean delivered = read == latest && change == Change.NONE;
                read.check(delivered);
                // ACK filtering can consume a current entry. A stale generation must never consume it.
                if (read != latest || change != Change.ACK) {
                    assertThat(read.readCount.getExpectedReadCount()).isEqualTo(delivered ? 0 : 1);
                }
            }
        }
        assertThat(reader.isClosed()).isEqualTo(change == Change.CLOSE);
        assertThat(reader.getReadPosition()).isEqualTo(expected);
        assertThat(reader.getMarkDeletedPosition()).isEqualTo(change == Change.ACK ? latest.start : originalAck);
        assertThat(observer.isMessageDeleted(first)).isFalse();
        if (!reader.isClosed()) {
            Read next = replacement != null ? replacement : issue(false);
            next.succeed();
            next.check(true);
            assertThat(reader.getReadPosition()).isEqualTo(expected.getNext());
        }
        assertThat(reader.getPendingReadOpsCount()).isZero();
    }

    private void deliverOne() {
        if (!deliveries.isEmpty()) {
            trace.append(" deliver");
            deliveries.removeFirst().run();
        }
    }

    @Test(timeOut = 30000)
    public void testRepositionDuringMissingLedgerAcknowledgment() {
        driver = Thread.currentThread();
        // Re-enter after the source advanced, before the ledger can auto-ACK any destination.
        Read revoked = issue(false);
        onAdvance = reader::rewind;
        revoked.fail(new LedgerNotExistException("source moved"));
        assertThat(onAdvance).isNull();
        revoked.checkFailure(LedgerNotExistException.class);
        assertThat(reader.getReadPosition()).isEqualTo(first);
        assertThat(reader.isMessageDeleted(first)).isFalse();
        assertThat(observer.isMessageDeleted(first)).isFalse();

        // The source stays current. A receiver that rewinds to the same coordinates no longer accepts
        // the old ACK, while the unmodified source still skips the missing ledger.
        Read valid = issue(true);
        onAdvance = observer::rewind;
        valid.fail(new LedgerNotExistException("destination moved"));
        assertThat(onAdvance).isNull();
        valid.check(false);
        assertThat(reader.isMessageDeleted(first)).isTrue();
        assertThat(observer.isMessageDeleted(first)).isFalse();
        assertThat(reader.getPendingReadOpsCount()).isZero();
    }
}
