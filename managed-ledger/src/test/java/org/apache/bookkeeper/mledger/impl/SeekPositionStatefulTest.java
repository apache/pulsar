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
import static org.awaitility.Awaitility.await;
import com.google.common.collect.Range;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.bookkeeper.client.PulsarMockReadHandleInterceptor;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException.Stage;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.RangeChangedException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.IndexedOffloader;
import org.apache.bookkeeper.mledger.impl.cache.InflightReadsLimiter;
import org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheManagerImpl;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Compare PIP-509 with a linear scan after generated operations on the same ledger. Set
 * PULSAR_SEEK_TEST_STRESS=true for the full run or PULSAR_SEEK_TEST_SEED to replay one seed per scenario.
 * Use --rerun on the Gradle test task when changing environment variables.
 */
public class SeekPositionStatefulTest extends MockedBookKeeperTestCase {
    private enum Scenario {
        BASIC(200, 100), FAULTS(200, 100), INTERLEAVING(100, 100), OFFLOAD(100, 50);

        final int steps;
        final int seeds;

        Scenario(int steps, int seeds) {
            this.steps = steps;
            this.seeds = seeds;
        }
    }

    private enum Action {
        APPEND, ROLL, REOPEN, TRUNCATE, SEARCH, CONTINUE, SEEK, READ, FAIL_READ, FAIL_EVALUATE, RETRY,
        BEGIN_ADD, CONFIRM, BEGIN_SEARCH, COMPLETE, FAIL_PENDING, CANCEL, TIMEOUT, CANCEL_DEPENDENT,
        CLOSE_PENDING, FENCE_PENDING, OFFLOAD, SEARCH_INDEX, FAIL_OFFLOAD
    }

    private record Item(Position position, int value) {}

    private record Query(Range<Position> range, int target, Range<Position> original) {
        Query(Range<Position> range, int target) {
            this(range, target, range);
        }
    }

    @DataProvider(propagateFailureAsTestFailure = true)
    public Object[][] sequences() {
        String seed = System.getenv("PULSAR_SEEK_TEST_SEED");
        boolean stress = Boolean.parseBoolean(System.getenv("PULSAR_SEEK_TEST_STRESS"));
        List<Object[]> cases = new ArrayList<>();
        for (Scenario scenario : Scenario.values()) {
            int count = seed == null && stress ? scenario.seeds : 1;
            long first = seed == null ? 509L : Long.decode(seed);
            for (int i = 0; i < count; i++) {
                cases.add(new Object[]{scenario, first + i});
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        config.setMaxCacheSize(0);
        config.setManagedLedgerMaxReadsInFlightSize(10_000);
    }

    @Test(dataProvider = "sequences", timeOut = 60000)
    public void compareWithRetainedEntries(Scenario scenario, long seed) throws Exception {
        bkc.setDefaultAddEntryDelayMillis(0);
        Random random = new Random(seed);
        if (scenario == Scenario.BASIC && (seed & 1) == 1) {
            factory.getEntryCacheManager().updateCacheSizeAndThreshold(1024 * 1024);
        }
        @Cleanup
        IndexedOffloader offloader = new IndexedOffloader(random.nextInt(2, 7));
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setMaxEntriesPerLedger(1000)
                .setRetentionTime(-1, TimeUnit.HOURS)
                .setRetentionSizeInMB(-1);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setReadAheadEnabled(false);
        config.setAutoSkipNonRecoverableData(scenario == Scenario.FAULTS);
        if (scenario == Scenario.OFFLOAD) {
            offloader.getOffloadPolicies().setManagedLedgerOffloadedReadPriority(
                    OffloadedReadPriority.TIERED_STORAGE_FIRST);
            config.setLedgerOffloader(offloader);
        }
        Sequence sequence = new Sequence(scenario, random, config, offloader);
        try (sequence) {
            sequence.run();
        } catch (Exception | AssertionError e) {
            throw new AssertionError("scenario=" + scenario + ", seed=" + seed + "\n" + sequence.history, e);
        }
    }

    private final class Sequence implements AutoCloseable {
        private final Scenario scenario;
        private final Random random;
        private final ManagedLedgerConfig config;
        private final IndexedOffloader offloader;
        private final StringBuilder history = new StringBuilder();
        private final List<Item> retained = new ArrayList<>();
        private final InflightReadsLimiter limiter =
                ((RangeEntryCacheManagerImpl) factory.getEntryCacheManager()).getInflightReadsLimiter();
        private final long permits = limiter.getRemainingBytes();
        private ManagedLedgerImpl ledger;
        private long writer;
        private int value;
        private ManagedCursor cursor;
        private Position unread;
        private Position seekTo;
        private Query continuation;
        private Query retry;
        private CompletableFuture<Void> addGate;
        private Future<Position> pendingAdd;
        private Attempt pending;

        Sequence(Scenario scenario, Random random, ManagedLedgerConfig config, IndexedOffloader offloader) {
            this.scenario = scenario;
            this.random = random;
            this.config = config;
            this.offloader = offloader;
        }

        void run() throws Exception {
            open();
            if (scenario == Scenario.OFFLOAD) {
                // Start with enough entries for an interior index lookup even on short runs.
                for (int i = 0; i < 12; i++) {
                    value = i;
                    append();
                }
                roll();
                append();
                offload();
                execute(Action.SEARCH_INDEX);
            }
            for (int step = 1; step <= scenario.steps; step++) {
                Action action = choose(step == scenario.steps);
                history.append(step).append(' ').append(action);
                execute(action);
                assertThat(ledger.getNumberOfEntries()).isEqualTo(retained.size());
                if (!retained.isEmpty()) {
                    assertThat(ledger.getLastConfirmedEntry()).isEqualTo(retained.getLast().position());
                }
                history.append('\n');
            }
            assertThat(pendingAdd).isNull();
            assertThat(pending).isNull();
            if (scenario == Scenario.OFFLOAD) {
                assertThat(offloader.indexLookups.get()).isPositive();
            }
        }

        private boolean hasWriterEntries() {
            return !retained.isEmpty() && retained.getLast().position().getLedgerId() == writer;
        }

        private boolean canTrim() {
            return hasWriterEntries() && retained.getFirst().position().getLedgerId() < writer;
        }

        private Action choose(boolean last) {
            if (pendingAdd != null) {
                return last || random.nextBoolean() ? Action.CONFIRM : Action.SEARCH;
            }
            List<Action> choices = new ArrayList<>();
            if (pending != null) {
                if (last) {
                    return Action.COMPLETE;
                }
                choices.addAll(List.of(Action.APPEND, Action.APPEND, Action.COMPLETE, Action.FAIL_PENDING,
                        Action.CANCEL, Action.TIMEOUT, Action.CANCEL_DEPENDENT));
                if (hasWriterEntries()) {
                    choices.addAll(List.of(Action.CLOSE_PENDING, Action.FENCE_PENDING));
                }
            } else {
                choices.addAll(List.of(Action.APPEND, Action.APPEND, Action.SEARCH, Action.SEARCH));
                if (retry != null) {
                    choices.addAll(List.of(Action.RETRY, Action.RETRY));
                }
                if (continuation != null) {
                    choices.add(Action.CONTINUE);
                }
                if (hasWriterEntries()) {
                    choices.add(Action.REOPEN);
                }
                if (scenario == Scenario.INTERLEAVING && !last) {
                    choices.add(Action.BEGIN_ADD);
                }
                if (!retained.isEmpty()) {
                    switch (scenario) {
                        case BASIC -> {
                            if (seekTo != null) {
                                choices.add(Action.SEEK);
                            }
                            if (cursor != null) {
                                choices.add(Action.READ);
                            }
                        }
                        case FAULTS -> choices.addAll(List.of(Action.FAIL_READ, Action.FAIL_EVALUATE));
                        case INTERLEAVING -> {
                            if (!last) {
                                choices.addAll(List.of(Action.BEGIN_SEARCH, Action.BEGIN_SEARCH));
                            }
                        }
                        case OFFLOAD -> {
                            choices.addAll(List.of(Action.SEARCH_INDEX, Action.FAIL_OFFLOAD, Action.FAIL_EVALUATE));
                            var moved = offloader.offloadedLedgers();
                            if (hasWriterEntries() && retained.stream().map(item -> item.position().getLedgerId())
                                    .anyMatch(id -> id < writer && !moved.contains(id))) {
                                choices.add(Action.OFFLOAD);
                            }
                        }
                    }
                }
            }
            if (hasWriterEntries()) {
                choices.add(Action.ROLL);
            }
            if (canTrim() && scenario != Scenario.OFFLOAD) {
                choices.add(Action.TRUNCATE);
            }
            return choices.get(random.nextInt(choices.size()));
        }

        private void execute(Action action) throws Exception {
            switch (action) {
                case APPEND -> append();
                case ROLL -> roll();
                case REOPEN -> {
                    closeLedger();
                    failure(ledger.asyncFindSeekPosition(Range.all(), entry -> true),
                            ManagedLedgerAlreadyClosedException.class);
                    open();
                }
                case TRUNCATE -> {
                    removeCursor();
                    ledger.asyncTruncate().get(5, TimeUnit.SECONDS);
                    retained.removeIf(item -> item.position().getLedgerId() < writer);
                    assertThat(ledger.getLedgersInfo().keySet()).containsExactly(writer);
                }
                case SEEK -> {
                    if (cursor == null) {
                        cursor = ledger.newNonDurableCursor(ledger.getPreviousPosition(retained.getFirst().position()));
                    }
                    cursor.seek(seekTo);
                    unread = seekTo;
                    history.append(' ').append(unread);
                }
                case READ -> read();
                case BEGIN_ADD -> {
                    Position confirmed = ledger.getLastConfirmedEntry();
                    addGate = bkc.addEntryResponseGate();
                    int next = nextValue();
                    pendingAdd = cachedExecutor.submit(() -> ledger.addEntry(new byte[]{(byte) next}));
                    await().pollInSameThread().pollDelay(0, TimeUnit.MILLISECONDS)
                            .pollInterval(1, TimeUnit.MILLISECONDS)
                            .atMost(5, TimeUnit.SECONDS).until(() -> addGate.getNumberOfDependents() > 0);
                    assertThat(pendingAdd.isDone()).isFalse();
                    assertThat(ledger.getLastConfirmedEntry()).isEqualTo(confirmed);
                }
                case CONFIRM -> confirm();
                case OFFLOAD -> offload();
                case BEGIN_SEARCH -> {
                    pending = new Attempt(nonEmptyQuery());
                    pending.pause();
                }
                case COMPLETE, FAIL_PENDING, CANCEL, TIMEOUT, CANCEL_DEPENDENT, CLOSE_PENDING, FENCE_PENDING -> {
                    pending.finish(action);
                    pending = null;
                }
                case FAIL_READ, FAIL_EVALUATE, FAIL_OFFLOAD -> {
                    Query query = action == Action.FAIL_OFFLOAD ? indexedQuery() : nonEmptyQuery();
                    new Attempt(query).fail(action == Action.FAIL_EVALUATE ? Stage.EVALUATE : Stage.READ);
                }
                case SEARCH, SEARCH_INDEX, CONTINUE, RETRY -> {
                    Query query = switch (action) {
                        case RETRY -> retry;
                        case CONTINUE -> continuation;
                        case SEARCH_INDEX -> indexedQuery();
                        default -> randomQuery();
                    };
                    Position before = cursor == null ? null : cursor.getReadPosition();
                    new Attempt(query).verify();
                    if (action == Action.RETRY) {
                        retry = null;
                    }
                    if (cursor != null) {
                        assertThat(cursor.getReadPosition()).isEqualTo(before);
                    }
                    if (action == Action.SEARCH_INDEX) {
                        assertThat(ledger.isReadFromOffloadedLedgerHandle(
                                retained.getFirst().position().getLedgerId())).isTrue();
                    }
                }
            }
        }

        private void open() throws Exception {
            ledger = (ManagedLedgerImpl) factory.open("stateful-seek", config);
            writer = ledger.getCurrentLedger().getId();
            history.append(" writer=").append(writer).append('\n');
        }

        private int nextValue() {
            // Keep absolute values monotone across truncation and include ties.
            value += random.nextInt(2);
            return value;
        }

        private void append() throws Exception {
            recordAppend(ledger.addEntry(new byte[]{(byte) nextValue()}));
        }

        private void confirm() throws Exception {
            addGate.complete(null);
            recordAppend(pendingAdd.get(5, TimeUnit.SECONDS));
            pendingAdd = null;
            addGate = null;
        }

        private void recordAppend(Position position) {
            long entryId = hasWriterEntries() ? retained.getLast().position().getEntryId() + 1 : 0;
            assertThat(position).isEqualTo(PositionFactory.create(writer, entryId));
            retained.add(new Item(position, value));
            history.append(' ').append(position).append('=').append(value).append(' ');
        }

        private void roll() {
            int original = config.getMaxEntriesPerLedger();
            try {
                config.setMaxEntriesPerLedger(1);
                ledger.rollCurrentLedgerIfFull();
            } finally {
                config.setMaxEntriesPerLedger(original);
            }
            await().pollInSameThread().pollDelay(0, TimeUnit.MILLISECONDS)
                            .pollInterval(1, TimeUnit.MILLISECONDS)
                    .atMost(5, TimeUnit.SECONDS).until(() -> ledger.getState() == ManagedLedgerImpl.State.LedgerOpened
                            && ledger.getCurrentLedger().getId() > writer);
            writer = ledger.getCurrentLedger().getId();
            history.append(" writer=").append(writer);
        }

        private void offload() throws Exception {
            ledger.offloadPrefix(retained.getLast().position());
            var moved = offloader.offloadedLedgers();
            assertThat(moved).containsAll(retained.stream().map(item -> item.position().getLedgerId())
                    .filter(id -> id < writer).distinct().toList());
            moved.forEach(ledger::invalidateReadHandle);
            history.append(" offloaded=").append(moved).append('\n');
        }

        private void read() throws Exception {
            List<Item> expected = retained.stream().filter(item -> item.position().compareTo(unread) >= 0)
                    .limit(1).toList();
            List<Entry> entries = ManagedLedgerUtils.readEntries(cursor, 1, PositionFactory.LATEST)
                    .get(5, TimeUnit.SECONDS);
            try {
                assertThat(entries.stream().map(SeekPositionStatefulTest::copy).toList()).isEqualTo(expected);
                if (!expected.isEmpty()) {
                    unread = expected.getFirst().position().getNext();
                }
            } finally {
                entries.forEach(Entry::release);
            }
        }

        private void removeCursor() throws Exception {
            if (cursor != null) {
                // A closed non-durable cursor remains registered and would participate in truncation.
                ledger.deleteCursor(cursor.getName());
                cursor = null;
            }
        }

        private void closeLedger() throws Exception {
            removeCursor();
            ledger.close();
        }

        @Override
        public void close() throws Exception {
            bkc.setReadHandleInterceptor(null);
            offloader.readInterceptor = null;
            if (pending != null) {
                pending.release.complete(null);
            }
            try {
                if (pendingAdd != null) {
                    confirm();
                }
            } finally {
                if (ledger != null) {
                    closeLedger();
                }
            }
        }

        private Query randomQuery() {
            if (pendingAdd != null) {
                return new Query(Range.all(), value);
            }
            if (retained.isEmpty()) {
                return new Query(Range.all(), value + 1);
            }
            Position a = retained.get(random.nextInt(retained.size())).position();
            Position b = retained.get(random.nextInt(retained.size())).position();
            Range<Position> range = switch (random.nextInt(7)) {
                case 0 -> Range.greaterThan(a);
                case 1 -> Range.lessThan(b);
                case 2 -> Range.singleton(a);
                case 3 -> a.compareTo(b) < 0 ? Range.closedOpen(a, b) : Range.openClosed(b, a);
                case 4 -> Range.atLeast(retained.getLast().position().getNext());
                default -> Range.all();
            };
            return new Query(range, random.nextInt(value + 3));
        }

        private Query nonEmptyQuery() {
            // A retry can itself fail, even without eliminating another candidate.
            if (retry != null && random.nextBoolean()
                    && retained.stream().anyMatch(item -> retry.range().contains(item.position()))) {
                return retry;
            }
            Position lower = retained.get(random.nextInt(retained.size())).position();
            Range<Position> range = random.nextBoolean() ? Range.atLeast(lower) : Range.all();
            int target = random.nextBoolean() ? value + 1 : retained.get(random.nextInt(retained.size())).value();
            return new Query(range, target);
        }

        private Query indexedQuery() {
            var ids = offloader.offloadedLedgers();
            List<Item> tiered = retained.stream().filter(item -> ids.contains(item.position().getLedgerId())).toList();
            int lower = tiered.getFirst().value();
            int upper = tiered.getLast().value();
            return new Query(bounds(tiered), random.nextInt(lower + 1, Math.max(lower + 2, upper + 1)));
        }

        // The candidates are frozen at invocation. Later writes may change the successor, never the match.
        private SeekResult expected(List<Item> candidates, int target) {
            if (candidates.isEmpty()) {
                return new SeekResult.Empty();
            }
            for (Item item : candidates) {
                if (item.value() >= target) {
                    return new SeekResult.Matched(item.position(), bounds(candidates));
                }
            }
            Position tail = candidates.getLast().position();
            Position next = retained.stream().map(Item::position).filter(p -> p.compareTo(tail) > 0).findFirst()
                    .orElseGet(() -> writer > tail.getLedgerId() ? PositionFactory.create(writer, 0) : tail.getNext());
            return new SeekResult.Exhausted(next, bounds(candidates));
        }

        private final class Attempt {
            private final Query query;
            private final List<Item> snapshot;
            private final List<Item> classified = new CopyOnWriteArrayList<>();
            private final CompletableFuture<Position> paused = new CompletableFuture<>();
            private final CompletableFuture<Void> release = new CompletableFuture<>();
            private final NonRecoverableLedgerException readError = new NonRecoverableLedgerException("injected read");
            private final IllegalStateException predicateError = new IllegalStateException("injected predicate");
            private CompletableFuture<SeekResult> result;

            Attempt(Query query) {
                this.query = query;
                snapshot = retained.stream().filter(item -> query.range().contains(item.position())).toList();
                history.append(' ').append(query);
            }

            private void start(int failEvaluation) {
                result = ledger.asyncFindSeekPosition(query.range(), entry -> {
                    Item item = copy(entry);
                    if (classified.size() + 1 == failEvaluation) {
                        paused.complete(item.position());
                        throw predicateError;
                    }
                    classified.add(item);
                    return item.value() >= query.target();
                });
            }

            void verify() throws Exception {
                start(0);
                checkSuccess();
            }

            private void checkSuccess() throws Exception {
                SeekResult actual = result.get(5, TimeUnit.SECONDS);
                assertThat(actual).isEqualTo(expected(snapshot, query.target()));
                assertThat(classified).doesNotHaveDuplicates().allMatch(snapshot::contains);
                if (actual instanceof SeekResult.Matched matched) {
                    assertThat(classified).extracting(Item::position).contains(matched.position());
                } else if (actual instanceof SeekResult.Exhausted) {
                    assertThat(classified).contains(snapshot.getLast());
                } else {
                    assertThat(classified).isEmpty();
                }
                history.append(" -> ").append(actual);
                actual.seekPosition().ifPresent(position -> seekTo = position);
                if (actual instanceof SeekResult.Exhausted exhausted) {
                    Position resume = exhausted.resumePosition();
                    continuation = query.original().contains(resume)
                            ? new Query(query.original().intersection(Range.atLeast(resume)), query.target()) : null;
                } else if (actual instanceof SeekResult.Matched) {
                    continuation = null;
                }
            }

            private int faultOrdinal() {
                if (snapshot.size() == 1 || snapshot.getFirst().value() >= query.target()) {
                    return 1;
                }
                int max = snapshot.size() > 2 && snapshot.getLast().value() >= query.target() ? 3 : 2;
                return random.nextInt(1, max + 1);
            }

            // Both storage paths return owned buffers. Close them on failure and let the cache own successes.
            void pause() throws Exception {
                int ordinal = faultOrdinal();
                AtomicInteger reads = new AtomicInteger();
                PulsarMockReadHandleInterceptor interceptor = (id, first, last, data) -> {
                    if (reads.incrementAndGet() != ordinal) {
                        return CompletableFuture.completedFuture(data);
                    }
                    paused.complete(PositionFactory.create(id, first));
                    return release.handle((ignored, error) -> {
                        if (error != null) {
                            data.close();
                            throw new CompletionException(error);
                        }
                        return data;
                    });
                };
                if (scenario == Scenario.OFFLOAD) {
                    // Only an actual tiered read may satisfy FAIL_OFFLOAD.
                    offloader.readInterceptor = interceptor;
                } else {
                    bkc.setReadHandleInterceptor(interceptor);
                }
                try {
                    start(0);
                    history.append(" held=").append(paused.get(5, TimeUnit.SECONDS));
                    assertThat(classified).hasSize(ordinal - 1);
                    assertThat(limiter.getRemainingBytes()).isLessThan(permits);
                } finally {
                    bkc.setReadHandleInterceptor(null);
                    offloader.readInterceptor = null;
                }
            }

            void fail(Stage stage) throws Exception {
                if (stage == Stage.READ) {
                    try {
                        pause();
                    } finally {
                        release.completeExceptionally(readError);
                    }
                } else {
                    start(faultOrdinal());
                }
                FindPositionException error = failure(result, FindPositionException.class);
                checkFailure(error, stage);
                retry = new Query(error.getRemaining(), query.target(), query.original());
            }

            private void checkFailure(FindPositionException error, Stage stage) throws Exception {
                assertThat(error.getStage()).isEqualTo(stage);
                assertThat(error.getCause()).isSameAs(stage == Stage.READ ? readError : predicateError);
                assertThat(error.getFailedAt()).isEqualTo(paused.get(5, TimeUnit.SECONDS));
                assertThat(classified).doesNotHaveDuplicates().allMatch(snapshot::contains);
                // Only completed comparisons can eliminate a candidate. A true probe can still be the first match.
                List<Item> possible = new ArrayList<>(snapshot);
                for (Item item : classified) {
                    possible.removeIf(candidate -> item.value() < query.target()
                            ? candidate.position().compareTo(item.position()) <= 0
                            : candidate.position().compareTo(item.position()) > 0);
                }
                assertThat(error.getRemaining()).isEqualTo(bounds(possible));
                assertThat(error.getRemaining().contains(error.getFailedAt())).isTrue();
                history.append(" failed=").append(error.getFailedAt())
                        .append(" remaining=").append(error.getRemaining());
            }

            private void closeDuringRead(Action action) throws Exception {
                if (action == Action.CLOSE_PENDING) {
                    ledger.close();
                    release.complete(null);
                    failure(result, ManagedLedgerAlreadyClosedException.class);
                } else {
                    ledger.setFenced();
                    release.completeExceptionally(readError);
                    var fenced = failure(result, ManagedLedgerFencedException.class);
                    assertThat(fenced.getSuppressed()).hasSize(1);
                    assertThat(fenced.getSuppressed()[0]).isInstanceOf(FindPositionException.class);
                    checkFailure((FindPositionException) fenced.getSuppressed()[0], Stage.READ);
                    var closed = new Futures.CloseFuture();
                    ledger.asyncClose(closed, null);
                    failure(closed, ManagedLedgerFencedException.class);
                    // A fenced close releases the read handles but leaves the mock writer open.
                    ledger.getCurrentLedger().close();
                }
                open();
            }

            void finish(Action action) throws Exception {
                int before = classified.size();
                if (action == Action.CLOSE_PENDING || action == Action.FENCE_PENDING) {
                    closeDuringRead(action);
                    assertThat(classified).hasSize(before);
                    retry = query;
                    return;
                }
                if (action == Action.CANCEL || action == Action.TIMEOUT) {
                    if (action == Action.CANCEL) {
                        assertThat(result.cancel(false)).isTrue();
                    } else {
                        failure(result.orTimeout(0, TimeUnit.SECONDS), TimeoutException.class);
                    }
                    release.complete(null);
                    await().pollInSameThread().pollDelay(0, TimeUnit.MILLISECONDS)
                            .pollInterval(1, TimeUnit.MILLISECONDS)
                            .atMost(5, TimeUnit.SECONDS).until(() -> limiter.getRemainingBytes() == permits);
                    assertThat(classified).hasSize(before);
                    retry = query;
                    return;
                }
                if (action == Action.CANCEL_DEPENDENT) {
                    assertThat(result.thenApply(SeekResult::seekPosition).cancel(false)).isTrue();
                }
                if (action == Action.FAIL_PENDING) {
                    release.completeExceptionally(readError);
                } else {
                    release.complete(null);
                }
                if (!retained.contains(snapshot.getFirst())) {
                    RangeChangedException changed = failure(result, RangeChangedException.class);
                    assertThat(changed.getRange()).isEqualTo(query.range());
                    if (action == Action.FAIL_PENDING) {
                        assertThat(changed.getCause()).isInstanceOf(FindPositionException.class);
                        checkFailure((FindPositionException) changed.getCause(), Stage.READ);
                    } else {
                        assertThat(changed.getCause()).isNull();
                    }
                    retry = query;
                } else if (action == Action.FAIL_PENDING) {
                    FindPositionException failed = failure(result, FindPositionException.class);
                    checkFailure(failed, Stage.READ);
                    retry = new Query(failed.getRemaining(), query.target(), query.original());
                } else {
                    checkSuccess();
                    return;
                }
                assertThat(classified).hasSize(before);
            }
        }
    }

    private static Range<Position> bounds(List<Item> entries) {
        return Range.closed(entries.getFirst().position(), entries.getLast().position());
    }

    private static Item copy(Entry entry) {
        return new Item(PositionFactory.create(entry.getPosition()), Byte.toUnsignedInt(entry.getData()[0]));
    }

    private static <T extends Throwable> T failure(CompletableFuture<?> future, Class<T> expected) throws Exception {
        Throwable error = future.handle((result, cause) -> cause).get(5, TimeUnit.SECONDS);
        assertThat(error).isNotNull();
        Throwable cause = FutureUtil.unwrapCompletionException(error);
        assertThat(cause).isInstanceOf(expected);
        return expected.cast(cause);
    }
}
