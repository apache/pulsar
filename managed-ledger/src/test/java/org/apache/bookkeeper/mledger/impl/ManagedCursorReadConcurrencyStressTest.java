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
import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheManagerImpl;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.Test;

public class ManagedCursorReadConcurrencyStressTest extends MockedBookKeeperTestCase {
    private static final int ENTRIES = 35;
    private final List<Position> positions = new ArrayList<>();
    private final ArrayDeque<String> history = new ArrayDeque<>();
    private ManagedCursorImpl cursor;

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        config.setManagedLedgerMaxReadsInFlightSize(4 * 1024 * 1024);
    }

    // Keep only a bounded suffix even in a soak run. The seed reproduces operations, not OS scheduling.
    private synchronized void trace(String event) {
        if (history.size() == 64) {
            history.removeFirst();
        }
        history.addLast(System.nanoTime() + " " + Thread.currentThread().getName() + " " + event);
    }

    private synchronized String recentEvents() {
        return String.join("\n", history);
    }

    @Test(timeOut = 3_600_000)
    public void testConcurrentReadReplayAndReposition() throws Exception {
        long seed = Long.getLong("pulsar.cursor.test.seed", 0x5EEDC0DEL);
        long seconds = Long.getLong("pulsar.cursor.test.stressSeconds", 3L);
        Random random = new Random(seed);
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(8)
                .setMetadataMaxEntriesPerLedger(128).setThrottleMarkDelete(0);
        config.setNewEntriesCheckDelayInMillis(0);
        config.setReadAheadEnabled(false);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("concurrent-cursor-reads", config);
        cursor = (ManagedCursorImpl) ledger.openCursor("reader");
        cursor.setInactive();
        positions.clear();
        for (int i = 0; i < ENTRIES; i++) {
            positions.add(ledger.addEntry(new byte[] {(byte) i}));
        }
        assertThat(positions.getFirst().getLedgerId()).isLessThan(positions.getLast().getLedgerId());
        var limiter = ((RangeEntryCacheManagerImpl) factory.getEntryCacheManager()).getInflightReadsLimiter();
        long capacity = limiter.getRemainingBytes();
        ExecutorService workers = Executors.newFixedThreadPool(3, new DefaultThreadFactory("cursor-race", true));
        long round = 0;
        try {
            int head = 0;
            long start = System.nanoTime();
            do {
                head = race(workers, random, round++, head);
            } while (round < 8 || System.nanoTime() - start < TimeUnit.SECONDS.toNanos(seconds));

            // After the mutators stop, recover the full backlog and consume it across every ledger.
            cursor.resetCursor(positions.getFirst());
            assertThat(cursor.getReadPosition()).isEqualTo(positions.getFirst());
            assertThat(readAndRelease(ManagedLedgerUtils.readEntries(cursor, ENTRIES, PositionFactory.LATEST)))
                    .containsExactlyElementsOf(positions);
            assertThat(cursor.hasMoreEntries()).isFalse();
            assertIdle();
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(limiter.getRemainingBytes()).isEqualTo(capacity));
        } catch (Throwable error) {
            throw new AssertionError("seed=" + seed + ", rounds=" + round + ", seconds=" + seconds
                    + "\n" + recentEvents(), error);
        } finally {
            workers.shutdownNow();
            assertThat(workers.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private enum Action {
        RESET, ACK_AND_SEEK, REWIND, SEEK
    }

    /**
     * Only the mutator can install a new generation. Both reads belong to the previous one, so the final
     * read position is known even when the order of the three completions is not. ACKs stay in the first
     * ledger, keeping the fixed data set available for backwards resets without a retention override.
     */
    private int race(ExecutorService workers, Random random, long round, int head) throws Exception {
        // Bound writes to the cursor metadata ledger while exercising both ACK and reset on short runs.
        Action action = switch ((int) (round % 128)) {
            case 0 -> Action.RESET;
            case 1, 2 -> Action.ACK_AND_SEEK;
            default -> random.nextBoolean() ? Action.SEEK : Action.REWIND;
        };
        int newHead = switch (action) {
            case RESET -> random.nextInt(3);
            case ACK_AND_SEEK -> head + 1;
            default -> head;
        };
        int target = switch (action) {
            case RESET, REWIND -> newHead;
            case ACK_AND_SEEK, SEEK -> random.nextInt(newHead, ENTRIES);
        };
        int from = random.nextInt(head, 16);
        int count = random.nextInt(9, 17);
        boolean wait = round % 11 == 3;
        Position start = wait ? positions.getLast().getNext() : positions.get(from);
        cursor.seek(start);
        Object generation = cursor.getReadGeneration();
        Set<Position> requested = Set.of(positions.get(from), positions.get(from + 1),
                positions.get(from + 8), positions.get(from + 16));

        // Alternate racing the submissions themselves with racing already submitted storage reads.
        boolean afterSubmission = (round & 1) != 0;
        CountDownLatch submitted = new CountDownLatch(afterSubmission ? 2 : 0);
        CyclicBarrier gate = new CyclicBarrier(3);
        trace("round=" + round + " head=" + head + " start=" + start + " count=" + count + " wait=" + wait
                + " replay=" + requested + " action=" + action + " target=" + target
                + " afterSubmit=" + afterSubmission);
        Callable<Void> read = () -> {
            gate.await(5, TimeUnit.SECONDS);
            trace("read start");
            boolean stale = generation != cursor.getReadGeneration();
            var result = cursor.readEntriesIfCurrent(generation, count, NO_MAX_SIZE_LIMIT,
                    PositionFactory.LATEST, wait);
            submitted.countDown();
            List<Position> batch = readAndRelease(result);
            trace("read done " + batch);
            if (stale || wait) {
                assertThat(batch).isEmpty();
            } else {
                assertThat(batch).hasSizeLessThanOrEqualTo(count).allMatch(p -> p.compareTo(start) >= 0);
            }
            return null;
        };
        Callable<Void> replay = () -> {
            gate.await(5, TimeUnit.SECONDS);
            trace("replay start");
            boolean stale = generation != cursor.getReadGeneration();
            var result = new CompletableFuture<List<Entry>>();
            cursor.asyncReplayEntriesIfCurrent(generation, requested, new ReadEntriesCallback() {
                @Override
                public void readEntriesComplete(List<Entry> entries, Object ctx) {
                    result.complete(entries);
                }

                @Override
                public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                    result.completeExceptionally(exception);
                }
            }, null, true);
            submitted.countDown();
            List<Position> batch = readAndRelease(result);
            trace("replay done " + batch);
            assertThat(batch).allMatch(requested::contains);
            if (stale) {
                assertThat(batch).isEmpty();
            }
            return null;
        };
        Callable<Void> move = () -> {
            gate.await(5, TimeUnit.SECONDS);
            assertThat(submitted.await(5, TimeUnit.SECONDS)).isTrue();
            trace(action + " start");
            switch (action) {
                case RESET -> cursor.resetCursor(positions.get(target));
                case REWIND -> cursor.rewind();
                case SEEK -> cursor.seek(positions.get(target));
                case ACK_AND_SEEK -> {
                    cursor.markDelete(positions.get(head));
                    trace("ACK done, seek start");
                    cursor.seek(positions.get(target));
                }
            }
            trace(action + " done at " + cursor.getReadPosition());
            return null;
        };
        var tasks = new ArrayList<>(List.of(read, replay, move));
        Collections.shuffle(tasks, random);
        for (var task : workers.invokeAll(tasks, 20, TimeUnit.SECONDS)) {
            task.get();
        }

        assertIdle();
        assertThat(cursor.getReadGeneration()).isNotSameAs(generation);
        assertThat(cursor.getReadPosition()).isEqualTo(positions.get(target));
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(
                newHead == 0 ? cursor.getManagedLedger().getPreviousPosition(positions.getFirst())
                        : positions.get(newHead - 1));
        assertThat(readAndRelease(ManagedLedgerUtils.readEntries(cursor, 1, PositionFactory.LATEST)))
                .containsExactly(positions.get(target));
        return newHead;
    }

    private void assertIdle() {
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(cursor.hasPendingReadRequest()).isFalse();
    }

    private List<Position> readAndRelease(CompletableFuture<List<Entry>> result) throws Exception {
        return result.thenApply(entries -> {
            try {
                List<Position> batch = new ArrayList<>(entries.size());
                for (Entry entry : entries) {
                    Position position = entry.getPosition();
                    assertThat(position).isEqualTo(positions.get(entry.getData()[0]));
                    batch.add(position);
                }
                assertThat(batch).isSorted().doesNotHaveDuplicates();
                return batch;
            } finally {
                entries.forEach(Entry::release);
            }
        }).get(10, TimeUnit.SECONDS);
    }
}
